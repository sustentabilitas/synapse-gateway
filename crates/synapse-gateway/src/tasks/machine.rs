//! `TaskBroker` — the A2A task state machine and its core, axum-free API.
//!
//! `TaskBroker::create` is the core API named by spec §5.2: it must be callable
//! with `--no-default-features`, because a task must be creatable before any
//! upstream call exists — that is the condition an external impulse creates, and
//! the reason this project keys tasks on a Synapse-minted id rather than the
//! upstream agent's own id. Nothing in this module depends on `axum`, `tasks-
//! sqlite`, or `tasks-postgres`; it depends only on `synapse_task_store`'s trait
//! and types, `uuid`, `chrono`, and `crate::trace_ctx` — all unconditional
//! dependencies of this crate.
//!
//! `next_state` is one total `match` on `(TaskState, &UpstreamEvent)`. It never
//! matches on specific terminal `TaskState` variants to decide terminality —
//! `TaskState::is_terminal()` is the single authority, enforced here by a match
//! guard — and it carries no catch-all arm: every arm names a specific
//! `UpstreamEvent` variant, so adding a new variant (a later task's new
//! broker-owned transition) makes this match non-exhaustive at compile time
//! until the new case is handled, rather than silently falling through a
//! wildcard.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use serde_json::{json, Value};
use thiserror::Error;
use uuid::Uuid;

use synapse_task_store::{
    LeaseClaim, NewTaskEvent, ParkedRequest, PushConfig, TaskEvent, TaskRecord, TaskState,
    TaskStore, TaskStoreError,
};

use super::{TaskLimits, TasksMode};

/// An event the broker applies to a task's state machine.
///
/// Deliberately minimal: only the broker-owned conditions Task 5 is responsible
/// for (spec §5.3's guard/quota/upstream-unavailable rows) plus the two §5.13
/// outcomes of deriving state from an upstream frame. Cancel, lease expiry, and
/// the human-in-the-loop `approve` verdict are later tasks' own broker-owned
/// transitions (Tasks 14, 17, 18 respectively) and will extend this enum —
/// which, by construction (see the module docs on `next_state`), forces every
/// arm of `next_state` to be revisited when they do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamEvent {
    /// Guard verdict `block`.
    GuardBlocked,
    /// Quota admission denied.
    QuotaDenied,
    /// Upstream unreachable after the retry budget is exhausted.
    UpstreamUnavailable,
    /// An upstream frame whose state was successfully derived (spec §5.13).
    Frame(TaskState),
    /// An upstream frame whose state could not be derived (spec §5.13) — never
    /// blocks the data plane; absorbed by `apply` as a degraded-marking, not a
    /// state transition.
    Unparseable,
    /// Task 16: a fresh quota lease, re-acquired against the task's tenant
    /// immediately before dispatching an approved action, was denied.
    /// Deliberately a distinct variant from `QuotaDenied` (not reused) so the
    /// stored `failure_reason` — `"quota_after_approval"` — can never be
    /// confused with an ordinary pre-admission quota rejection: an operator
    /// reading the record must see at a glance that a human already approved
    /// this action and quota still stopped it, not that approval was somehow
    /// a way around the spend ceiling.
    QuotaDeniedAfterApproval,
    /// Task 16: the pending-approval deadline (`SYNAPSE_TASKS_APPROVAL_TTL_SECS`,
    /// spec §5.5) elapsed before an operator recorded a decision.
    ApprovalExpired,
    /// Task 18 (spec §5.7/§5.13): the reaper recovered a task whose owning
    /// replica's lease expired and either found no basis to resume it (the
    /// agent card does not declare `capabilities.streaming`, so there is no
    /// upstream method to resubscribe with) or made one re-attach attempt
    /// that did not reach a terminal state. `failure_reason` is
    /// `"lease_expired"` — a distinct string from every other failure
    /// reason this broker stores, so an operator reading the record can
    /// tell "the replica that was brokering this died" apart from an
    /// ordinary upstream or quota failure.
    LeaseExpired,
}

impl UpstreamEvent {
    /// One representative of each variant, for the totality test. The specific
    /// `TaskState` carried by `Frame` does not affect which match arm of
    /// `next_state` fires (the arm only inspects the variant tag), so any value
    /// is representative.
    pub const ALL: [Self; 8] = [
        Self::GuardBlocked,
        Self::QuotaDenied,
        Self::UpstreamUnavailable,
        Self::Frame(TaskState::Working),
        Self::Unparseable,
        Self::QuotaDeniedAfterApproval,
        Self::ApprovalExpired,
        Self::LeaseExpired,
    ];
}

/// Why `next_state` refused a transition. Deliberately a single named variant
/// today — `next_state`'s totality means a new failure mode adds a new named
/// variant here, never a catch-all.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum TransitionError {
    /// The task is already in a terminal state (`TaskState::is_terminal()`).
    /// `apply` maps this to "count as a late frame and return the existing
    /// record" rather than surfacing it as an error — upstream agents race
    /// cancellation routinely, and a late frame must not resurrect a task.
    #[error("task is in a terminal state and cannot transition")]
    Terminal,
}

/// The total state-transition function. See the module docs for the shape
/// constraints this satisfies.
pub fn next_state(from: TaskState, ev: &UpstreamEvent) -> Result<TaskState, TransitionError> {
    match (from, ev) {
        // An uninterpretable frame is never an attempted transition — it never
        // blocks the data plane (spec §5.13), even on an already-terminal task,
        // so it bypasses the terminal check below entirely.
        (_, UpstreamEvent::Unparseable) => Ok(from),

        (state, _) if state.is_terminal() => Err(TransitionError::Terminal),

        (_, UpstreamEvent::GuardBlocked) => Ok(TaskState::Rejected),
        (_, UpstreamEvent::QuotaDenied) => Ok(TaskState::Rejected),
        (_, UpstreamEvent::UpstreamUnavailable) => Ok(TaskState::Failed),
        (_, UpstreamEvent::Frame(to)) => Ok(*to),
        (_, UpstreamEvent::QuotaDeniedAfterApproval) => Ok(TaskState::Rejected),
        (_, UpstreamEvent::ApprovalExpired) => Ok(TaskState::Rejected),
        (_, UpstreamEvent::LeaseExpired) => Ok(TaskState::Failed),
    }
}

/// The result of [`TaskBroker::apply`]: the task's current record, plus
/// whether *this call's own event* was absorbed as a late frame (the task
/// had already reached a terminal state, by the snapshot `apply` itself
/// read or by a race discovered at its own `transition` call) rather than
/// genuinely applied.
///
/// Fix round 1, Important 5: deliberately reported per call, not read back
/// from [`TaskBroker::late_frame_count`] — that counter is one `AtomicU64`
/// shared by every task this broker ever sees, so a caller that diffs two
/// reads of it to decide "was *my* event absorbed?" gets a false positive
/// whenever a *different* task's late frame lands in the same window (and
/// a worker that treats a false positive as "nothing happened" can abandon
/// a transition that, per this very struct's `record`, fully succeeded).
#[derive(Debug, Clone)]
pub struct ApplyOutcome {
    pub record: TaskRecord,
    pub late_frame: bool,
    /// Critical 1 (whole-branch review): `true` exactly when this call is
    /// the one that drove the task into a terminal state while an
    /// operator's `task_approved` decision was still undispatched (no newer
    /// [`TASK_DISPATCHED_EVENT_TYPE`] marker) — an approved action that
    /// will now never be performed. Not limited to a call whose `before`
    /// state was `InputRequired` itself: a two-hop route through `Working`
    /// (an ordinary live-continuation stream, see `record_abandoned_
    /// approval_if_any`'s own docs) loses the same approval on its *second*
    /// `apply` call, and that call is the one this flag must catch. Reported
    /// per call,
    /// for the same reason `late_frame` is (see this struct's own docs
    /// above): a caller must be able to tell *its own* call apart from some
    /// other task's event landing in the same window. See `TaskBroker::
    /// apply`'s docs for why this is recorded rather than honoured, and
    /// `record_abandoned_approval_if_any` for the mechanism.
    pub approval_abandoned: bool,
}

/// `event_type` for the durable "this approval was acted on" marker
/// `dispatch_approved` appends once its own `InputRequired -> Working`
/// transition has committed (see `pending_approval`'s docs below). Lives
/// here, not in `tasks::dispatch`, because [`pending_approval`] — the
/// predicate both this module's own [`TaskBroker::apply`] and `tasks::
/// dispatch`/`tasks::reaper` need — reads it, and `machine` must stay
/// buildable under `--no-default-features` (no `server`-gated module can
/// be named from here).
pub(super) const TASK_DISPATCHED_EVENT_TYPE: &str = "task_dispatched";

/// `event_type` for Critical 1's abandonment record — see
/// `record_abandoned_approval_if_any`.
const TASK_APPROVAL_ABANDONED_EVENT_TYPE: &str = "task_approval_abandoned";

/// The `failure_reason` string stored alongside a broker-owned transition, or
/// `None` for events that do not fail the task. Exact strings are pinned by
/// spec §5.3.
fn failure_reason_for(ev: &UpstreamEvent) -> Option<&'static str> {
    match ev {
        UpstreamEvent::GuardBlocked => Some("content_policy"),
        UpstreamEvent::QuotaDenied => Some("quota"),
        UpstreamEvent::UpstreamUnavailable => Some("upstream_unavailable"),
        UpstreamEvent::QuotaDeniedAfterApproval => Some("quota_after_approval"),
        UpstreamEvent::ApprovalExpired => Some("approval_expired"),
        UpstreamEvent::LeaseExpired => Some("lease_expired"),
        UpstreamEvent::Frame(_) | UpstreamEvent::Unparseable => None,
    }
}

/// Derives the `UpstreamEvent` implied by a single brokered A2A result or SSE
/// frame, independent of which JSON-RPC method produced it.
///
/// This function never inspects a method name at all, which is what satisfies
/// spec §5.13's requirement that the non-standard `STREAMING_METHODS` aliases
/// (`SendStreamingMessage`, `SubscribeToTask`) are "treated as their standard
/// equivalents for state derivation": an aliased frame and its canonical
/// counterpart are parsed identically by construction, because there is no
/// method-name branch to diverge on.
///
/// Handles the v0.3 flat `Task` / `TaskStatusUpdateEvent` shape (`status.state`
/// at the top level) and the v1.0 `statusUpdate` / `status_update` wrapper (the
/// same `status.state` one level down, matching the camelCase/snake_case split
/// `guard/leaves.rs` already handles for the same envelopes). A flat
/// `TaskArtifactUpdateEvent` and a v1.0 `artifactUpdate` / `artifact_update`
/// wrapper carry no task state by design, so they — and anything else with no
/// `status` object at all — derive no event (`None`): the caller simply does
/// not call `apply` for a frame that was never going to change the state.
///
/// Returns `Some(UpstreamEvent::Unparseable)` when a `status` object *is*
/// present but its `state` is missing or not one of the eight known A2A
/// states — a frame that asserts task state and fails to say what it is, which
/// is the "frame whose state cannot be derived" spec §5.13 requires to mark the
/// task `degraded` rather than being silently dropped or mistaken for a routine
/// non-state frame. The same `Unparseable` result applies when a `statusUpdate`
/// / `status_update` wrapper key is present but its payload carries no `status`
/// object at all: the envelope *identifies itself* as a status update, so a
/// frame that cannot be read is exactly the "cannot be derived" case, not a
/// routine non-state frame — unlike an unwrapped flat value with no `status`
/// key (a `TaskArtifactUpdateEvent`, a bare `Message`, or anything else that
/// never carried state by design), which still derives no event (`None`).
pub fn derive_event_from_envelope(value: &Value) -> Option<UpstreamEvent> {
    let wrapped = ["statusUpdate", "status_update"]
        .iter()
        .find_map(|key| value.get(key));
    let unwrapped = wrapped.unwrap_or(value);

    match unwrapped.get("status") {
        Some(status) => {
            let state = status
                .get("state")
                .and_then(|s| serde_json::from_value::<TaskState>(s.clone()).ok());
            Some(state.map_or(UpstreamEvent::Unparseable, UpstreamEvent::Frame))
        }
        // A recognized wrapper with no `status` payload asserts task state and
        // fails to say what it is; an unwrapped value with no `status` key
        // never asserted state in the first place.
        None if wrapped.is_some() => Some(UpstreamEvent::Unparseable),
        None => None,
    }
}

/// The caller-supplied fields of a new task. Everything else on `TaskRecord` —
/// the minted id, `Submitted` state, timestamps, captured `traceparent`, lease,
/// seq, usage, `degraded` and `failure_reason` — is broker- or store-owned and
/// not settable at creation.
#[derive(Debug, Clone)]
pub struct NewTask {
    pub agent_id: String,
    pub tenant: String,
    pub workspace: Option<String>,
    pub user: Option<String>,
    pub context_id: Option<String>,
}

/// Mints task ids, owns the state machine, and is the entry point every later
/// task calls (spec §5.2). Generic over `Arc<dyn TaskStore>`, so it works
/// against any backend — including, under `--no-default-features`, none of the
/// compiled-in ones, as long as the caller supplies some `TaskStore`
/// implementation reachable from that build.
/// Fired by `TaskBroker::apply` on exactly the two state-driven push events —
/// entering a terminal state, entering `InputRequired` — from the single
/// choke point every transition path (guard-blocked, quota-denied,
/// upstream-unavailable, and every derived-frame transition alike) already
/// goes through. Any later task's own dispatch worker (the plan names Task
/// 16) inherits this wiring for free rather than needing its own call site.
///
/// Declared here, unconditional, rather than naming `crate::tasks::push`'s
/// `PushHandle`/`PushEvent` directly: those live behind
/// `#[cfg(feature = "server")]` (delivery needs `synapse_identity::StsSigner`
/// and a real `reqwest::Client`), while `TaskBroker` is this crate's core API
/// and must keep building under `--no-default-features`. `PushHandle`
/// implements this trait (`tasks/push.rs`) so a caller holding one can pass
/// it to `TaskBroker::with_push_notifier` without this module ever naming a
/// gated type — and without `TaskBroker` carrying a feature-gated field.
pub trait PushNotifier: Send + Sync {
    /// A task entered `state`, which is terminal (`state.is_terminal()`).
    fn notify_terminal(&self, task_id: &str, state: TaskState);
    /// A task entered `TaskState::InputRequired`.
    fn notify_input_required(&self, task_id: &str);
    /// An `Action::Notify` guard match fired on `task_id` (Task 13, spec's
    /// HITL milestone). Unlike the two methods above, this is never driven
    /// by a state transition through `apply` — a notify is deliberately not
    /// a lifecycle move, so `TaskBroker::notify` (the one caller of this
    /// method) calls it directly rather than from `notify_push`.
    fn notify_ambient(&self, task_id: &str);
}

pub struct TaskBroker {
    store: Arc<dyn TaskStore>,
    mode: TasksMode,
    limits: TaskLimits,
    late_frames: AtomicU64,
    unparseable_frames: AtomicU64,
    /// Wired by `with_push_notifier`; `None` whenever nothing constructed a
    /// push dispatcher (every build without `feature = "server"`, and every
    /// test in this plan that predates Task 9 or doesn't exercise push
    /// delivery) — `apply` simply skips the notification in that case.
    push_notifier: Option<Arc<dyn PushNotifier>>,
    /// `SYNAPSE_TASKS_PUSH_ALLOWLIST` (`Config::tasks_push_allowlist`, parsed
    /// and validated at boot), consulted by both the registration-time check
    /// in `tasks/push.rs`'s `set` (via `push_allowlist()`) and the
    /// delivery-time check in `PushDispatcher` (via `with_push_allowlist`,
    /// wrapped into that module's own `PushAllowlist`) — the same list, so
    /// an allowlisted internal target is actually registrable, not merely
    /// accepted by delivery after being refused at registration.
    push_allowlist: Vec<String>,
}

impl TaskBroker {
    pub fn new(store: Arc<dyn TaskStore>, mode: TasksMode, limits: TaskLimits) -> Self {
        Self {
            store,
            mode,
            limits,
            late_frames: AtomicU64::new(0),
            unparseable_frames: AtomicU64::new(0),
            push_notifier: None,
            push_allowlist: Vec::new(),
        }
    }

    /// Attaches the push notifier (in production, Task 9's `PushHandle`)
    /// `apply` fires on entering a terminal state or `InputRequired`.
    /// Builder-style so every caller that never wires push delivery pays
    /// nothing (the field stays `None`, and `apply` skips the check).
    pub fn with_push_notifier(mut self, notifier: Arc<dyn PushNotifier>) -> Self {
        self.push_notifier = Some(notifier);
        self
    }

    /// Attaches `SYNAPSE_TASKS_PUSH_ALLOWLIST` (see the field doc above).
    pub fn with_push_allowlist(mut self, allowlist: Vec<String>) -> Self {
        self.push_allowlist = allowlist;
        self
    }

    /// The allowlist `tasks/push.rs`'s registration-time check consults —
    /// the same list `with_push_allowlist` attached, so it can never drift
    /// from what the delivery-time check (built from the same
    /// `Config::tasks_push_allowlist`) honors.
    pub fn push_allowlist(&self) -> &[String] {
        &self.push_allowlist
    }

    pub fn mode(&self) -> TasksMode {
        self.mode
    }

    pub fn limits(&self) -> TaskLimits {
        self.limits
    }

    /// Frames absorbed because they arrived after the task reached a terminal
    /// state (spec §5.3). A plain local counter, not a metric: Task 7 owns
    /// registering `synapse_a2a_task_late_frames_total` and reads this (or
    /// diffs successive reads of it) to feed that counter, so this broker has
    /// no dependency on `GatewayMetrics`.
    pub fn late_frame_count(&self) -> u64 {
        self.late_frames.load(Ordering::Relaxed)
    }

    /// Frames whose state could not be derived (spec §5.13). Same contract as
    /// `late_frame_count`, for `synapse_a2a_task_unparseable_frames_total`.
    pub fn unparseable_frame_count(&self) -> u64 {
        self.unparseable_frames.load(Ordering::Relaxed)
    }

    /// The core API (spec §5.2): mints a UUIDv7 task id, captures the current
    /// `traceparent` if one is active on this Tokio task, and persists
    /// `Submitted` with no `upstream_task_id` — representable before any
    /// upstream call exists, which is the whole point.
    /// Fetches the current record for a task id, for the proxy's own
    /// pre-dispatch lookups (resolving an inbound Synapse id to its upstream
    /// id, deciding whether an id was ever brokered at all). Not part of the
    /// state machine itself — a plain passthrough to the store.
    pub async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
        self.store.get(task_id).await
    }

    /// Records the upstream agent's own task id on first contact (spec
    /// §5.6). A plain passthrough to the store, kept on the broker so callers
    /// never need the underlying `Arc<dyn TaskStore>` directly.
    pub async fn set_upstream_task_id(
        &self,
        task_id: &str,
        upstream_task_id: &str,
    ) -> Result<(), TaskStoreError> {
        self.store
            .set_upstream_task_id(task_id, upstream_task_id)
            .await
    }

    /// Marks a task `degraded` without changing its `state` (spec §5.13
    /// diagnostic metadata) — a plain passthrough to the store, kept on the
    /// broker for the same reason `get`/`set_upstream_task_id` are: callers
    /// should never need the underlying `Arc<dyn TaskStore>` directly. Not
    /// refused on a terminal task, so an unconfirmed `tasks/cancel` can
    /// durably record its own uncertainty on the record it just moved to
    /// `Canceled`.
    pub async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
        self.store.mark_degraded(task_id).await
    }

    /// Stores a push-notification config for a task (Task 8, spec §5.8) — a
    /// plain passthrough to the store, kept on the broker for the same
    /// reason `get`/`mark_degraded` are: `tasks/pushNotificationConfig/*` is
    /// handled entirely by `crate::tasks::push` and must never need the
    /// underlying `Arc<dyn TaskStore>` directly.
    pub async fn set_push_config(
        &self,
        task_id: &str,
        cfg: &PushConfig,
    ) -> Result<(), TaskStoreError> {
        self.store.set_push_config(task_id, cfg).await
    }

    /// Lists every push-notification config stored for a task. Same
    /// passthrough rationale as `set_push_config`.
    pub async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
        self.store.push_configs(task_id).await
    }

    /// Deletes one push-notification config by id. `Ok(false)` (not an
    /// error) when no such config exists — the store's own contract, kept
    /// intact across this passthrough.
    pub async fn delete_push_config(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<bool, TaskStoreError> {
        self.store.delete_push_config(task_id, config_id).await
    }

    /// Appends one entry to a task's event log, returning the seq the store
    /// allocated for it. Same passthrough rationale as `mark_degraded`/
    /// `set_push_config`: `tasks::events::EventLog` (Task 10) must never
    /// need the underlying `Arc<dyn TaskStore>` directly.
    pub async fn append_event(
        &self,
        task_id: &str,
        event: &NewTaskEvent,
    ) -> Result<u64, TaskStoreError> {
        self.store.append_event(task_id, event).await
    }

    /// Reads a task's event log after `after_seq`. Same passthrough
    /// rationale as `append_event`.
    pub async fn read_events(
        &self,
        task_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<TaskEvent>, TaskStoreError> {
        self.store.read_events(task_id, after_seq, limit).await
    }

    /// Fires an `Action::Notify` guard match (Task 13, spec's HITL
    /// milestone) for `task_id`: appends a `"notify"` event to the task's
    /// own log (`event_type: "notify"`, `details: {"policy", "scanners"}`,
    /// the one audit trail Notify leaves behind — the request itself is
    /// forwarded unchanged, nothing else is persisted) and, when a push
    /// notifier is attached, enqueues delivery to every subscribed push
    /// target. Delivery is filtered by `EventFilter::NOTIFY` entirely inside
    /// the dispatcher this hands off to (`PushDispatcher`'s background
    /// loop) — a config whose `events` filter excludes `notify` (the
    /// default) never receives this.
    ///
    /// Deliberately **not** part of `apply` and never touches `next_state`:
    /// a notify is not a lifecycle move, so the task's `state` is left
    /// exactly as it was — the caller never sees a transitioned record back
    /// from this call, only the event's own seq.
    pub async fn notify(
        &self,
        task_id: &str,
        policy: &str,
        scanners: &[String],
    ) -> Result<u64, TaskStoreError> {
        let event = NewTaskEvent {
            timestamp: Utc::now(),
            event_type: "notify".to_string(),
            details: json!({ "policy": policy, "scanners": scanners }),
        };
        let seq = self.store.append_event(task_id, &event).await?;
        if let Some(notifier) = self.push_notifier.as_ref() {
            notifier.notify_ambient(task_id);
        }
        Ok(seq)
    }

    /// Parks `request` for human approval (Task 14, spec §5.5): a plain
    /// passthrough to `TaskStore::park`, which is atomic with the move to
    /// `InputRequired` (store guarantee 5), plus firing `notify_input_required`
    /// on success through the same `push_notifier` `apply` uses for an
    /// upstream `input-required` frame — a push subscriber must not be able
    /// to tell a guard-parked task apart from an upstream-signaled one.
    /// Deliberately bypasses `next_state`/`apply` entirely: the store's own
    /// atomicity already covers the state move, and there is no
    /// `UpstreamEvent` to derive here — the caller (`a2a_proxy.rs`) decided
    /// to park *before* any upstream call was ever made.
    pub async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
        self.store.park(task_id, request).await?;
        if let Some(notifier) = self.push_notifier.as_ref() {
            notifier.notify_input_required(task_id);
        }
        Ok(())
    }

    /// Retrieves and consumes a task's parked request (if any) — a plain
    /// passthrough to `TaskStore::take_parked`, kept on the broker for the
    /// same reason `get`/`mark_degraded` are. Single-shot by the store's own
    /// contract: a second call returns `Ok(None)`.
    pub async fn take_parked(
        &self,
        task_id: &str,
    ) -> Result<Option<ParkedRequest>, TaskStoreError> {
        self.store.take_parked(task_id).await
    }

    /// Claims a lease on a task via the store's compare-and-swap (spec
    /// §5.7) — a plain passthrough to `TaskStore::claim_lease`, kept on the
    /// broker for the same reason every other store operation here is.
    /// Task 16's dispatch worker is the first caller: it is the single
    /// arbiter that guarantees an approved task is ever dispatched upstream
    /// by at most one replica. See `TaskStore::claim_lease`'s own docs for
    /// the exact CAS semantics (`expected: None` asserts "currently
    /// unleased"; a lost race is `Ok(LeaseClaim::Conflict { .. })`, not an
    /// error).
    pub async fn claim_lease(
        &self,
        task_id: &str,
        owner: &str,
        expected: Option<&str>,
        ttl: Duration,
    ) -> Result<LeaseClaim, TaskStoreError> {
        self.store.claim_lease(task_id, owner, expected, ttl).await
    }

    /// Lists non-terminal tasks whose leases have expired (spec §5.7) — a
    /// plain passthrough to `TaskStore::expired_leases`, kept on the broker
    /// for the same reason every other store operation here is. Task 18's
    /// `Reaper` is the first caller: it is the single read path that turns
    /// an abandoned lease (the owning replica died before `LeaseGuard`'s
    /// `Drop` could release it) into recovery work.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
        self.store.expired_leases(limit).await
    }

    /// Hands out a clone of the underlying `Arc<dyn TaskStore>` — needed by
    /// `tasks::lease::LeaseGuard::acquire`, whose heartbeat loop and release
    /// run in a detached `tokio::spawn`ed task that must outlive any
    /// borrow of `self`. Every other store operation on this type takes
    /// `&self` and returns once the single call it wraps completes; this is
    /// the one exception, and exists only so `dispatch.rs` (and any other
    /// `LeaseGuard` caller) can hold a lease independently of the broker
    /// that claimed it.
    ///
    /// Its only in-tree caller (`tasks::dispatch`) is `server`-gated, so
    /// under `--no-default-features` this has none — same situation as
    /// `tasks/mod.rs`'s `state_to_str`, and the same fix.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(crate) fn store_handle(&self) -> Arc<dyn TaskStore> {
        Arc::clone(&self.store)
    }

    /// Lists tasks for the admin inbox (Task 15, spec §5.5) — a plain
    /// passthrough to `TaskStore::list`, kept on the broker for the same
    /// reason `get`/`take_parked` are.
    pub async fn list(
        &self,
        filter: &synapse_task_store::TaskListFilter,
    ) -> Result<Vec<synapse_task_store::TaskListRow>, TaskStoreError> {
        self.store.list(filter).await
    }

    pub async fn create(&self, spec: NewTask) -> Result<TaskRecord, TaskStoreError> {
        let now = Utc::now();
        let record = TaskRecord {
            task_id: Uuid::now_v7().to_string(),
            agent_id: spec.agent_id,
            tenant: spec.tenant,
            workspace: spec.workspace,
            user: spec.user,
            context_id: spec.context_id,
            state: TaskState::Submitted,
            upstream_task_id: None,
            created_at: now,
            updated_at: now,
            traceparent: crate::trace_ctx::current_trace_context()
                .map(|ctx| ctx.format_traceparent()),
            lease_owner: None,
            lease_expires_at: None,
            last_seq: 0,
            input_tokens: 0,
            output_tokens: 0,
            cost_usd: 0.0,
            degraded: false,
            failure_reason: None,
        };
        self.store.create(&record).await?;
        Ok(record)
    }

    /// Applies an upstream event to a task, driving it through `next_state`.
    ///
    /// A transition refused because the task is already terminal is absorbed,
    /// not surfaced as an error: the late-frame counter is incremented and the
    /// task's current record is returned as `Ok`. This applies on *either* of
    /// two paths — `next_state` itself refusing (`TransitionError::Terminal`,
    /// decided from the snapshot read at the top of this method), or the
    /// snapshot being stale: another caller's transition can land in the
    /// window between this method's read and its own `store.transition` call,
    /// in which case `next_state` saw a non-terminal snapshot and returned
    /// `Ok`, but the store itself refuses with `TaskStoreError::TerminalState`
    /// (the same race `cancel_racing_terminal_frame_leaves_one_terminal_state`
    /// proves the store produces). Spec §5.3 calls this routine — "upstream
    /// agents race with cancellation routinely" — so both paths must be
    /// absorbed identically; only the second re-reads, since its snapshot is
    /// known stale.
    ///
    /// An `Unparseable` frame never reaches `next_state`'s terminal check at
    /// all — it marks the task `degraded` via `TaskStore::mark_degraded`,
    /// which itself is not refused on a terminal task, and counts it as
    /// unparseable rather than late.
    ///
    /// **Critical 1 (whole-branch review).** Chosen as the one choke point
    /// for the undispatched-approval check (`record_abandoned_approval_if_
    /// any`, called from the successful-transition arm below) rather than
    /// each call site that can drive a task terminal (`a2a_proxy.rs`'s live
    /// path, `tasks::dispatch`'s worker, `tasks::reaper`'s recovery path):
    /// this is the single place every one of those already passes through
    /// on the way to a terminal state, including any future writer that
    /// does too, so the check cannot be skipped by a call site that forgets
    /// it — which three independent writers remembering it correctly
    /// cannot promise. The cost is that `machine` (unconditional, must
    /// build under `--no-default-features`) now owns `pending_approval`,
    /// previously `tasks::dispatch`-only; see that function's own docs.
    pub async fn apply(
        &self,
        task_id: &str,
        ev: UpstreamEvent,
    ) -> Result<ApplyOutcome, TaskStoreError> {
        let current = self
            .store
            .get(task_id)
            .await?
            .ok_or(TaskStoreError::NotFound)?;

        match (next_state(current.state, &ev), ev) {
            (Ok(_), UpstreamEvent::Unparseable) => {
                self.unparseable_frames.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(
                    target: "synapse::tasks",
                    task_id = %task_id,
                    "uninterpretable upstream frame; marking task degraded"
                );
                self.store
                    .mark_degraded(task_id)
                    .await
                    .map(|record| ApplyOutcome {
                        record,
                        late_frame: false,
                        approval_abandoned: false,
                    })
            }
            (Ok(to), ev) => {
                let reason = failure_reason_for(&ev);
                match self.store.transition(task_id, to, reason).await {
                    Ok(updated) => {
                        let approval_abandoned =
                            self.record_abandoned_approval_if_any(&current, to).await;
                        self.notify_push(task_id, updated.state);
                        Ok(ApplyOutcome {
                            record: updated,
                            late_frame: false,
                            approval_abandoned,
                        })
                    }
                    Err(TaskStoreError::TerminalState { .. }) => {
                        self.absorb_late_frame(task_id, "raced a concurrent terminal transition")
                            .await
                    }
                    Err(other) => Err(other),
                }
            }
            (Err(TransitionError::Terminal), _) => {
                self.absorb_late_frame(task_id, "arrived after a terminal state")
                    .await
            }
        }
    }

    /// Critical 1 (whole-branch review, residual fix): when the transition
    /// this call just committed landed on a terminal `to`, checks whether
    /// an operator's `task_approved` decision was still undispatched
    /// (`pending_approval`, the exact predicate `dispatch_approved` admits
    /// on and `reaper::reap_one` defers on) — and, if so, records it as
    /// abandoned: a `warn!` naming the task, a durable
    /// `task_approval_abandoned` event (so an auditor reading the log sees
    /// *why* `task_approved` stands with no `task_dispatched` forever, not
    /// silence), and `true` on the returned `ApplyOutcome` so the caller
    /// can count `synapse_a2a_task_approval_abandoned_total` exactly once.
    ///
    /// **Deliberately does not gate on `before.state`.** An earlier
    /// version of this guard additionally required `before.state ==
    /// TaskState::InputRequired`, on the reasoning that an abandoned
    /// approval can only ever be lost from `InputRequired`. That reasoning
    /// does not hold: `next_state` maps `Frame(to) => Ok(*to)` from *any*
    /// non-terminal state, so `InputRequired -> Working -> terminal` is an
    /// ordinary two-`apply` sequence, and `a2a_proxy.rs`'s own
    /// `promote_working` (`!self.promoted_to_working`, latched `true` on
    /// the first frame of *every* stream) makes this the route every
    /// `message/stream`/`tasks/resubscribe` continuation on an approved
    /// task takes — including a single-frame stream whose one frame is
    /// `completed`: `LifecycleWork::apply` still applies `Frame(Working)`
    /// before `Frame(terminal)`, so by the second `apply` call
    /// `before.state` is `Working`, not `InputRequired`, and the old guard
    /// missed it. `pending_approval` is already the real predicate — it
    /// reads the event log, not `TaskRecord::state` (see this module's own
    /// `reaper.rs` docs, which make exactly this argument for the
    /// reaper's equivalent check) and returns `None` for a properly-
    /// dispatched or never-approved task — so dropping the state half of
    /// the guard introduces no false positives; it only removes a false
    /// negative. The cost is one event-log read per terminal transition,
    /// in place of the short-circuit the old `before.state` check gave on
    /// the overwhelmingly common path.
    ///
    /// **Honouring the approval here is not possible, only recording it
    /// is.** By the time this runs, `to` has already been decided by
    /// whatever produced `ev` — an upstream frame already received (the
    /// live continuation's own response), or a guard/quota/lease-expiry
    /// verdict with no upstream call coming at all — and the store has
    /// already committed `to`. There is no "perform the approved action
    /// instead" available at a choke point that only ever sees a decision
    /// already made; that would require *preventing* the terminal
    /// transition in the first place, which would mean failing or stalling
    /// the live client's own in-flight call on account of a background
    /// approval it has no way to know about — exactly the outcome the
    /// advisory-lease ruling (`a2a_proxy.rs`'s own docs) already rejected
    /// as worse than the race it prevents. Recording is therefore the only
    /// correct response, not a fallback.
    async fn record_abandoned_approval_if_any(&self, before: &TaskRecord, to: TaskState) -> bool {
        if !to.is_terminal() {
            return false;
        }
        let Some(resume) = pending_approval(self, &before.task_id, before.last_seq).await else {
            return false;
        };
        tracing::warn!(
            target: "synapse::tasks",
            task_id = %before.task_id,
            to = ?to,
            "an operator-approved action was never dispatched before the task reached a \
             terminal state; the approval is abandoned"
        );
        let event = NewTaskEvent {
            timestamp: Utc::now(),
            event_type: TASK_APPROVAL_ABANDONED_EVENT_TYPE.to_string(),
            details: json!({ "to": to, "resume": resume }),
        };
        if let Err(e) = self.store.append_event(&before.task_id, &event).await {
            tracing::warn!(
                target: "synapse::tasks",
                task_id = %before.task_id,
                error = %e,
                "failed to record the task_approval_abandoned event; the loss above is still \
                 logged, but not durably"
            );
        }
        true
    }

    /// Fires `push_notifier`, if one is attached, for exactly the two
    /// state-driven push events — called only from `apply`'s successful-
    /// transition arm (never for an absorbed late frame or an unparseable
    /// frame, neither of which is a real transition). A no-op whenever
    /// `push_notifier` is `None` (every build without `feature = "server"`
    /// and every caller that never wired one), so this is always safe to
    /// call unconditionally.
    fn notify_push(&self, task_id: &str, state: TaskState) {
        let Some(notifier) = self.push_notifier.as_ref() else {
            return;
        };
        if state.is_terminal() {
            notifier.notify_terminal(task_id, state);
        } else if state == TaskState::InputRequired {
            notifier.notify_input_required(task_id);
        }
    }

    /// Counts a late frame and returns the task's current record as `Ok`,
    /// rather than surfacing the refusal as an error. Always re-reads: the
    /// caller's own snapshot may be the very thing that is stale (the raced
    /// case in `apply`'s docs above), so this must not trust it.
    async fn absorb_late_frame(
        &self,
        task_id: &str,
        reason: &str,
    ) -> Result<ApplyOutcome, TaskStoreError> {
        self.late_frames.fetch_add(1, Ordering::Relaxed);
        let current = self
            .store
            .get(task_id)
            .await?
            .ok_or(TaskStoreError::NotFound)?;
        tracing::debug!(
            target: "synapse::tasks",
            task_id = %task_id,
            state = ?current.state,
            reason = %reason,
            "late frame absorbed"
        );
        Ok(ApplyOutcome {
            record: current,
            late_frame: true,
            // Never the abandoning call: whichever actor first committed the
            // InputRequired -> terminal move already ran
            // `record_abandoned_approval_if_any` on *that* call (see
            // `apply`'s docs); every later arrival lands here instead,
            // finding the task already terminal, and must not re-record
            // (or re-count) a loss someone else already recorded.
            approval_abandoned: false,
        })
    }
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
/// `tasks::dispatch`'s `dispatch_approved`). The log is not actually bounded
/// by `TaskLimits::max_events_per_task` the way this function used to claim:
/// that cap is enforced only at `EventLog::append_then_forward` (frame
/// appends) — broker-direct appends (`push.rs`'s `push_delivery_*`,
/// `admin.rs`'s `task_approved`, and `tasks::dispatch`'s own
/// `task_dispatched`/`dispatch_result`) bypass it, so the log can exceed the
/// cap. A head-anchored window would then exclude the newest events, which
/// now matters for more than "which payload to resume": since this read
/// also decides exactly-once (the paragraph above), a boundary falling
/// between an adjacent `task_approved` and its marker would make a genuine,
/// already-acted-on-or-not approval misread. Reading the tail makes both
/// problems moot. `dispatch_approved` calls this twice — once as a
/// pre-claim admission filter, once as a post-claim re-read — each call
/// still costing exactly this one read, never an extra query beyond it.
/// `TaskBroker::apply`'s own `record_abandoned_approval_if_any` is a third
/// caller, costing one more such read, only on the already-rare path of a
/// task leaving `InputRequired` for a terminal state.
///
/// `pub(super)` (Task 18 fix round 1, Critical; moved here from `tasks::
/// dispatch` for Critical 1 of the whole-branch review): `tasks::reaper`
/// re-reads this same predicate under its own claim before deciding whether
/// a lease-expired row is actually abandoned, or is instead a human-approved
/// action still waiting for `tasks::dispatch`'s own sweep to dispatch it,
/// and `TaskBroker::apply` (this module) now re-reads it too, before
/// committing any task out of `InputRequired` into a terminal state. All
/// three — `tasks::dispatch`, `tasks::reaper`, and `machine` itself — trust
/// the exact same read rather than each maintaining an independently-kept
/// copy of "is there an undispatched approval", which is cheaper and safer
/// than letting any of them drift from the others.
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

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;
    use serde_json::json;
    use synapse_task_store::memory::MemoryTaskStore;

    /// Captures every `PushNotifier` call `TaskBroker::apply` makes, for
    /// asserting exactly-once delivery wiring without needing Task 9's real
    /// `PushHandle` (which lives behind `feature = "server"` and this
    /// module must keep testable without it).
    #[derive(Default)]
    struct SpyNotifier {
        terminal: Mutex<Vec<(String, TaskState)>>,
        input_required: Mutex<Vec<String>>,
        ambient: Mutex<Vec<String>>,
    }

    impl PushNotifier for SpyNotifier {
        fn notify_terminal(&self, task_id: &str, state: TaskState) {
            self.terminal.lock().push((task_id.to_string(), state));
        }

        fn notify_input_required(&self, task_id: &str) {
            self.input_required.lock().push(task_id.to_string());
        }

        fn notify_ambient(&self, task_id: &str) {
            self.ambient.lock().push(task_id.to_string());
        }
    }

    fn test_broker_with_notifier() -> (TaskBroker, Arc<SpyNotifier>) {
        let store: Arc<dyn TaskStore> = Arc::new(MemoryTaskStore::new());
        let spy = Arc::new(SpyNotifier::default());
        let broker = TaskBroker::new(store, TasksMode::Mirror, TaskLimits::default())
            .with_push_notifier(spy.clone());
        (broker, spy)
    }

    /// Proves `TaskBroker::apply` fires the attached `PushNotifier` on
    /// exactly the two state-driven push events — entering a terminal
    /// state, entering `InputRequired` — and only then: not on an ordinary
    /// non-matching transition, and not on a late frame absorbed after the
    /// task is already terminal (which must never double-fire the terminal
    /// notification it already sent).
    #[tokio::test]
    async fn apply_fires_push_notifier_on_terminal_and_input_required_only() {
        let (broker, spy) = test_broker_with_notifier();
        let record = broker
            .create(NewTask {
                agent_id: "agent".into(),
                tenant: "tenant".into(),
                workspace: None,
                user: None,
                context_id: None,
            })
            .await
            .unwrap();
        let task_id = record.task_id;

        // Entering InputRequired fires notify_input_required, not notify_terminal.
        broker
            .apply(&task_id, UpstreamEvent::Frame(TaskState::InputRequired))
            .await
            .unwrap();
        assert_eq!(*spy.input_required.lock(), vec![task_id.clone()]);
        assert!(spy.terminal.lock().is_empty());

        // An ordinary non-matching transition fires neither.
        broker
            .apply(&task_id, UpstreamEvent::Frame(TaskState::Working))
            .await
            .unwrap();
        assert_eq!(spy.input_required.lock().len(), 1);
        assert!(spy.terminal.lock().is_empty());

        // Entering a terminal state fires notify_terminal exactly once.
        broker
            .apply(&task_id, UpstreamEvent::Frame(TaskState::Completed))
            .await
            .unwrap();
        assert_eq!(
            *spy.terminal.lock(),
            vec![(task_id.clone(), TaskState::Completed)]
        );

        // A late frame arriving after terminal is absorbed, not a real
        // transition — it must not double-fire the terminal notification.
        broker
            .apply(&task_id, UpstreamEvent::Frame(TaskState::Completed))
            .await
            .unwrap();
        assert_eq!(
            spy.terminal.lock().len(),
            1,
            "a late frame after terminal must not re-fire the push notifier"
        );
        assert_eq!(broker.late_frame_count(), 1);
    }

    /// With no notifier attached (the default — every build without
    /// `feature = "server"`, and every caller that never opted in),
    /// `apply` must still drive the state machine normally; the notifier
    /// hook must be purely additive.
    #[tokio::test]
    async fn apply_without_a_push_notifier_still_transitions_normally() {
        let store: Arc<dyn TaskStore> = Arc::new(MemoryTaskStore::new());
        let broker = TaskBroker::new(store, TasksMode::Mirror, TaskLimits::default());
        let record = broker
            .create(NewTask {
                agent_id: "agent".into(),
                tenant: "tenant".into(),
                workspace: None,
                user: None,
                context_id: None,
            })
            .await
            .unwrap();

        let outcome = broker
            .apply(&record.task_id, UpstreamEvent::Frame(TaskState::Completed))
            .await
            .unwrap();
        assert_eq!(outcome.record.state, TaskState::Completed);
        assert!(!outcome.late_frame);
    }

    /// `TaskBroker::notify` (Task 13) appends a `"notify"` event carrying
    /// the firing policy and scanner names, fires the attached
    /// `PushNotifier`'s `notify_ambient` (never `notify_terminal`/
    /// `notify_input_required` — this is not a state-driven push event),
    /// and leaves the task's `state` exactly where it was: no call in this
    /// test ever goes through `apply`/`next_state`, by construction, so a
    /// mutation that routed `notify` through the lifecycle machinery would
    /// surface here as a state no longer equal to `Working`.
    #[tokio::test]
    async fn notify_appends_an_event_fires_the_notifier_and_leaves_state_unchanged() {
        let (broker, spy) = test_broker_with_notifier();
        let record = broker
            .create(NewTask {
                agent_id: "agent".into(),
                tenant: "tenant".into(),
                workspace: None,
                user: None,
                context_id: None,
            })
            .await
            .unwrap();
        let task_id = record.task_id;
        broker
            .apply(&task_id, UpstreamEvent::Frame(TaskState::Working))
            .await
            .unwrap();

        let seq = broker
            .notify(&task_id, "default", &["secrets".to_string()])
            .await
            .unwrap();

        let events = broker.read_events(&task_id, 0, 10).await.unwrap();
        let notify_event = events
            .iter()
            .find(|e| e.seq == seq)
            .expect("notify must append an event at the seq it returns");
        assert_eq!(notify_event.event_type, "notify");
        assert_eq!(notify_event.details["policy"], "default");
        assert_eq!(notify_event.details["scanners"], json!(["secrets"]));

        assert_eq!(
            *spy.ambient.lock(),
            vec![task_id.clone()],
            "notify must fire notify_ambient, not notify_terminal/notify_input_required"
        );
        assert!(spy.terminal.lock().is_empty());
        assert!(spy.input_required.lock().is_empty());

        let current = broker.get(&task_id).await.unwrap().unwrap();
        assert_eq!(
            current.state,
            TaskState::Working,
            "notify must never change task state"
        );
    }

    /// With no notifier attached, `notify` must still append the event
    /// (the "log" half of Notify is unconditional); it simply has nothing
    /// to fire delivery through.
    #[tokio::test]
    async fn notify_without_a_push_notifier_still_appends_the_event() {
        let store: Arc<dyn TaskStore> = Arc::new(MemoryTaskStore::new());
        let broker = TaskBroker::new(store, TasksMode::Mirror, TaskLimits::default());
        let record = broker
            .create(NewTask {
                agent_id: "agent".into(),
                tenant: "tenant".into(),
                workspace: None,
                user: None,
                context_id: None,
            })
            .await
            .unwrap();

        broker
            .notify(&record.task_id, "default", &["pii".to_string()])
            .await
            .unwrap();

        let events = broker.read_events(&record.task_id, 0, 10).await.unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, "notify");
    }

    /// `TaskBroker::park` (Task 14) moves the task to `InputRequired` and
    /// fires `notify_input_required` — the same push signal `apply` fires
    /// for an upstream `input-required` frame, never `notify_terminal`/
    /// `notify_ambient` — and `take_parked` returns the exact request that
    /// was parked, exactly once.
    #[tokio::test]
    async fn park_transitions_to_input_required_and_fires_the_same_push_signal() {
        let (broker, spy) = test_broker_with_notifier();
        let record = broker
            .create(NewTask {
                agent_id: "agent".into(),
                tenant: "tenant".into(),
                workspace: None,
                user: None,
                context_id: None,
            })
            .await
            .unwrap();
        let task_id = record.task_id;
        broker
            .apply(&task_id, UpstreamEvent::Frame(TaskState::Working))
            .await
            .unwrap();

        let parked = ParkedRequest {
            request_id: "req-1".to_string(),
            data: json!({ "policy": "default", "scanners": ["role_override"] }),
        };
        broker.park(&task_id, &parked).await.unwrap();

        let current = broker.get(&task_id).await.unwrap().unwrap();
        assert_eq!(current.state, TaskState::InputRequired);
        assert_eq!(
            *spy.input_required.lock(),
            vec![task_id.clone()],
            "park must fire notify_input_required, the same signal an \
             upstream input-required frame fires"
        );
        assert!(spy.terminal.lock().is_empty());
        assert!(spy.ambient.lock().is_empty());

        let taken = broker
            .take_parked(&task_id)
            .await
            .unwrap()
            .expect("the parked request must be retrievable");
        assert_eq!(taken.request_id, "req-1");
        assert_eq!(taken.data["policy"], "default");

        assert!(
            broker.take_parked(&task_id).await.unwrap().is_none(),
            "take_parked must be single-shot"
        );
    }

    #[test]
    fn next_state_is_total_over_every_state_event_pair() {
        for state in TaskState::ALL {
            for event in UpstreamEvent::ALL {
                // The call itself must not panic; every pair is a named Ok or Err.
                match next_state(state, &event) {
                    Ok(_) => {
                        // A terminal state must refuse every event except
                        // `Unparseable` (which is never an attempted transition
                        // at all, by design — see the module docs). Without
                        // this, deleting the terminal guard in `next_state`
                        // would still pass this test.
                        assert!(
                            !state.is_terminal() || matches!(event, UpstreamEvent::Unparseable),
                            "terminal state {state:?} accepted {event:?}"
                        );
                    }
                    Err(TransitionError::Terminal) => {
                        assert!(
                            state.is_terminal(),
                            "TransitionError::Terminal returned for non-terminal state {state:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn guard_block_rejects_with_content_policy_reason() {
        assert_eq!(
            next_state(TaskState::Submitted, &UpstreamEvent::GuardBlocked),
            Ok(TaskState::Rejected)
        );
        assert_eq!(
            failure_reason_for(&UpstreamEvent::GuardBlocked),
            Some("content_policy")
        );
    }

    #[test]
    fn quota_rejection_reason_is_quota() {
        assert_eq!(
            next_state(TaskState::Submitted, &UpstreamEvent::QuotaDenied),
            Ok(TaskState::Rejected)
        );
        assert_eq!(
            failure_reason_for(&UpstreamEvent::QuotaDenied),
            Some("quota")
        );
    }

    /// Task 18 (spec §5.7): the reaper's own failure path — a lease-expired
    /// task fails with a distinct reason from every other failure, never
    /// silently reusing `"upstream_unavailable"` or `"approval_expired"`.
    ///
    /// RED evidence: before this variant existed, `next_state`/
    /// `failure_reason_for` had no arm for it at all — the match was
    /// non-exhaustive over `UpstreamEvent::ALL`, so this test (and
    /// `next_state_is_total_over_every_state_event_pair`) could not even be
    /// written against the old enum, let alone pass.
    #[test]
    fn lease_expired_fails_with_lease_expired_reason() {
        assert_eq!(
            next_state(TaskState::Working, &UpstreamEvent::LeaseExpired),
            Ok(TaskState::Failed)
        );
        assert_eq!(
            failure_reason_for(&UpstreamEvent::LeaseExpired),
            Some("lease_expired")
        );
    }

    #[test]
    fn upstream_unavailable_fails_with_reason() {
        assert_eq!(
            next_state(TaskState::Working, &UpstreamEvent::UpstreamUnavailable),
            Ok(TaskState::Failed)
        );
        assert_eq!(
            failure_reason_for(&UpstreamEvent::UpstreamUnavailable),
            Some("upstream_unavailable")
        );
    }

    #[test]
    fn derives_state_from_v03_flat_task_and_v1_wrapper_envelopes() {
        // v0.3 flat `Task` result.
        let flat_task = json!({
            "kind": "task",
            "status": { "state": "completed" }
        });
        assert_eq!(
            derive_event_from_envelope(&flat_task),
            Some(UpstreamEvent::Frame(TaskState::Completed))
        );

        // v0.3 flat `TaskStatusUpdateEvent` — same top-level `status.state` shape,
        // and reachable via either a canonical method name or one of the
        // STREAMING_METHODS aliases (SendStreamingMessage, SubscribeToTask) —
        // this function never looks at the method name, so both parse identically.
        let flat_status_update = json!({
            "kind": "status-update",
            "taskId": "t-1",
            "status": { "state": "working" }
        });
        assert_eq!(
            derive_event_from_envelope(&flat_status_update),
            Some(UpstreamEvent::Frame(TaskState::Working))
        );

        // v1.0 `statusUpdate` wrapper (camelCase).
        let v1_status_camel = json!({
            "statusUpdate": { "status": { "state": "input-required" } }
        });
        assert_eq!(
            derive_event_from_envelope(&v1_status_camel),
            Some(UpstreamEvent::Frame(TaskState::InputRequired))
        );

        // v1.0 `status_update` wrapper (snake_case).
        let v1_status_snake = json!({
            "status_update": { "status": { "state": "failed" } }
        });
        assert_eq!(
            derive_event_from_envelope(&v1_status_snake),
            Some(UpstreamEvent::Frame(TaskState::Failed))
        );

        // Flat `TaskArtifactUpdateEvent` and the v1.0 `artifactUpdate` /
        // `artifact_update` wrappers carry no task state by design: no event.
        let flat_artifact_update = json!({
            "kind": "artifact-update",
            "taskId": "t-1",
            "artifact": { "artifactId": "a-1", "parts": [{ "text": "chunk" }] }
        });
        assert_eq!(derive_event_from_envelope(&flat_artifact_update), None);

        let v1_artifact_camel = json!({
            "artifactUpdate": { "artifact": { "parts": [{ "text": "chunk" }] } }
        });
        assert_eq!(derive_event_from_envelope(&v1_artifact_camel), None);

        let v1_artifact_snake = json!({
            "artifact_update": { "artifact": { "parts": [{ "text": "chunk" }] } }
        });
        assert_eq!(derive_event_from_envelope(&v1_artifact_snake), None);

        // A status object asserting state, but with an unrecognized value, is
        // uninterpretable rather than a silent no-op.
        let unknown_state = json!({ "status": { "state": "frobnicating" } });
        assert_eq!(
            derive_event_from_envelope(&unknown_state),
            Some(UpstreamEvent::Unparseable)
        );

        // A `statusUpdate` / `status_update` wrapper is present — the envelope
        // identifies itself as a status update — but its payload carries no
        // `status` object at all. This must be `Unparseable`, not `None`: a
        // record silently stuck reporting its last state while a status-update
        // frame goes unread is exactly spec §5.13's unacceptable outcome.
        let v1_status_camel_no_status = json!({ "statusUpdate": { "taskId": "t-1" } });
        assert_eq!(
            derive_event_from_envelope(&v1_status_camel_no_status),
            Some(UpstreamEvent::Unparseable)
        );

        let v1_status_snake_no_status = json!({ "status_update": {} });
        assert_eq!(
            derive_event_from_envelope(&v1_status_snake_no_status),
            Some(UpstreamEvent::Unparseable)
        );
    }
}
