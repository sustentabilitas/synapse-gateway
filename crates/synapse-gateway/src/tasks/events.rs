//! `EventLog` — persist-then-forward for A2A SSE frames (spec §5.4, Task 10).
//!
//! `a2a_proxy.rs`'s `A2aSseStream` is the only caller: every frame it is
//! about to hand to the client first goes through
//! [`EventLog::append_then_forward`], so the store already contains the
//! frame before the client can possibly observe it. That ordering — persist,
//! *then* forward — is what makes a later replay (`tasks/resubscribe`, Task
//! 11) trustworthy: a client that resumes never sees a gap the store itself
//! doesn't already know about.
//!
//! Two things diverge deliberately by [`TasksMode`], per spec §5.4:
//!
//! - **`Broker`**: a failed append fails the stream (JSON-RPC `-32002`,
//!   [`crate::error::GatewayError::TaskLogAppendFailed`]) and marks the task
//!   `degraded` — the resumability guarantee is the product, so a store that
//!   cannot keep up must say so rather than silently lose a frame a client
//!   believes is replayable.
//! - **`Mirror`**: a failed append drops and counts
//!   (`synapse_a2a_task_writes_dropped_total`) and the frame still forwards
//!   — Mirror promises no replay, so losing the log entry is acceptable, but
//!   losing the *live* frame the client is actively watching is not. This is
//!   the opposite of the house `LedgerHandle` pattern (bounded channel, drop
//!   and count, never block) — correct for cost rows, wrong for a replay
//!   log, which is exactly why `Broker` and `Mirror` are separate names
//!   rather than a single feature flag.
//!
//! **Caps.** `TaskLimits::max_events_per_task` bounds the log independent of
//! mode. On reaching it, `append_then_forward` stops appending frame events
//! and records exactly one `"truncated"` marker event
//! ([`TRUNCATED_EVENT_TYPE`]) — the client's stream is never interrupted by
//! this (`AppendOutcome::Truncated` is forwarded exactly like `Stored`), and
//! `record.degraded` stays `false`: reaching a configured limit is expected,
//! not a fault. A later replay reading the log back (Task 11) sees that
//! marker explicitly rather than silently serving a partial history.
//!
//! The cap check reads the task's current `last_seq` fresh from the store on
//! every call rather than caching a local count — `TaskRecord.last_seq` is
//! already the authoritative, store-maintained count of events appended, so
//! no second piece of mutable state is needed to track it. This costs an
//! extra round trip per frame.
//!
//! **The `>= max` region must *ensure* a marker exists, not fire on one
//! exact boundary value.** `append_event` is the only thing that bumps
//! `last_seq`, and Task 9's push-delivery events (`push_delivery_exhausted`,
//! `push_delivery_dropped`) share this task's own seq sequence — so a
//! push-delivery event landing while `last_seq == max` steps `last_seq` to
//! `max + 1` without ever appending a marker. A naive
//! `last_seq.cmp(&max)` match that appends the marker only on `Equal` would
//! then skip it forever on every later `Greater` call, leaving the log
//! silently stopped at `max` entries with nothing recording the truncation
//! — exactly the silently-partial-history outcome this module exists to
//! forbid. Instead, every call in the `>= max` region checks whether the
//! log's last entry is already a truncation marker
//! ([`TaskBroker::read_events`] at `last_seq - 1`) and appends one if it
//! is not — idempotent regardless of how far `last_seq` overshot `max`, and
//! still at most one marker ever, since the first call to find none makes
//! the next call's check true. This *is* a guarantee under concurrent
//! appends to the same task (unlike the narrow two-writers-both-miss race a
//! single-value-equality check would have), modulo `TasksMode::Broker`'s
//! own single-writer-per-task design (the lease CAS, Tasks 16-18) for the
//! read-then-write itself not being atomic.

use std::convert::Infallible;
use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use bytes::Bytes;
use chrono::Utc;
use futures::{Stream, StreamExt};
use serde_json::{json, Value};
use synapse_task_store::{NewTaskEvent, TaskEvent};

use super::machine::TaskBroker;
use super::rewrite::rewrite_outbound;
use super::TasksMode;
use crate::error::GatewayError;
use crate::telemetry::GatewayMetrics;

/// Pages read from the store per poll, both during replay (draining the
/// backlog) and the live tail. A page shorter than this is how
/// [`EventLog::replay_then_tail`] decides it has caught up to the live edge
/// and should start waiting [`super::TaskLimits::tail_poll_interval`]
/// between reads rather than hammering the store.
const REPLAY_PAGE_SIZE: usize = 500;

/// JSON-RPC error code `tasks/resubscribe`'s replay uses to report a
/// truncated log (see the module docs on [`TRUNCATED_EVENT_TYPE`]) — the
/// gap itself, never a silently-partial history.
const TRUNCATION_GAP_JSONRPC_CODE: i64 = -32011;

/// `event_type` for a persisted SSE frame — the base64-encoded raw bytes
/// (delimiter included) the client was forwarded, in `details.frame_b64`.
pub const FRAME_EVENT_TYPE: &str = "frame";

/// `event_type` for the single marker `append_then_forward` records when
/// `TaskLimits::max_events_per_task` is reached — see the module docs.
pub const TRUNCATED_EVENT_TYPE: &str = "truncated";

/// The outcome of one [`EventLog::append_then_forward`] call. In every case
/// the caller forwards the frame to the client unconditionally — the three
/// variants describe only what happened to the store, never anything the
/// client's own stream should react to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendOutcome {
    /// Persisted durably at this sequence number.
    Stored(u64),
    /// `max_events_per_task` was already reached (by this call or an
    /// earlier one for the same task); nothing further is appended for this
    /// frame. The truncation marker itself was written the first time this
    /// task crossed the cap, not on every later call.
    Truncated,
    /// The append failed and `TasksMode::Mirror`'s drop-and-count policy
    /// absorbed it (`synapse_a2a_task_writes_dropped_total`). Never produced
    /// in `TasksMode::Broker`, which fails the call instead — see the
    /// module docs.
    Degraded,
}

/// Persist-then-forward for one task's A2A SSE frames. Holds only an
/// `Arc<TaskBroker>` and an `Arc<GatewayMetrics>` — both cheap to clone — so
/// a fresh `EventLog` per stream is the intended usage; it carries no
/// per-task cache (see the module docs on why the cap check re-reads
/// `last_seq` instead).
pub struct EventLog {
    broker: Arc<TaskBroker>,
    metrics: Arc<GatewayMetrics>,
}

impl EventLog {
    pub fn new(broker: Arc<TaskBroker>, metrics: Arc<GatewayMetrics>) -> Self {
        Self { broker, metrics }
    }

    /// Persists `frame` to `task_id`'s event log *before* the caller may
    /// forward it to the client. Always returns a forwardable outcome: the
    /// one case that must stop the client's stream (`Broker` append
    /// failure) is signaled by `Err`, never by a variant of `AppendOutcome`
    /// the caller might mistake for "forward anyway".
    pub async fn append_then_forward(
        &self,
        task_id: &str,
        frame: &Bytes,
    ) -> Result<AppendOutcome, GatewayError> {
        let max_events = u64::from(self.broker.limits().max_events_per_task);
        let last_seq = self.current_last_seq(task_id).await;

        match last_seq < max_events {
            true => self.append_frame(task_id, frame).await,
            false => self.ensure_truncation_marker(task_id, last_seq).await,
        }
    }

    /// `tasks/resubscribe` (Task 11, spec §5.14): replays `task_id`'s event
    /// log starting after `after_seq`, then — once caught up to the live
    /// edge — tails it by polling
    /// [`super::TaskLimits::tail_poll_interval`] until the task reaches a
    /// terminal state or the caller drops this stream (a client
    /// disconnect). The store is the only source of truth for what "live"
    /// means here: this deliberately polls `read_events` rather than
    /// subscribing to anything, so a single SQLite-backed pod needs no
    /// message bus to support resumable streams.
    ///
    /// Every item is an already-delimited SSE `data:` frame, translated from
    /// the upstream agent's own task id to `task_id` (the Synapse id) via
    /// [`rewrite_outbound`] exactly like the live streaming path — a client
    /// resubscribing with the Synapse id it was given must never see a
    /// frame stamped with a different one. Non-frame log entries (Task 9's
    /// `push_delivery_*` events, [`TRUNCATED_EVENT_TYPE`]'s own marker) are
    /// never forwarded as-is; a truncation marker instead becomes one
    /// synthesized JSON-RPC error frame naming the gap, and ends the stream
    /// immediately — a replay across a truncated log must say so
    /// explicitly, never silently serve the surviving frames as though they
    /// were the whole history.
    ///
    /// Threads its cursor (`TailState`: `last_seq`, whether it has caught up
    /// to the live edge, and whether it is finished) through
    /// `futures::stream::unfold` rather than a mutable loop variable owned
    /// by this function — `unfold`, not `.scan()`, because each step is
    /// genuinely asynchronous (it awaits a store read) and must *update*
    /// the cursor across that await: `scan`'s closure borrows its state as
    /// `&mut S` for a `Future` type that is one fixed associated type across
    /// every call, which cannot name the per-call borrow's lifetime, so an
    /// async block capturing it does not type-check (confirmed: `error:
    /// lifetime may not live long enough` on the `&mut TailState` crossing
    /// the `.await`). `unfold` sidesteps this by passing the cursor *by
    /// value* into and back out of each step instead of by mutable
    /// reference, which is what actually makes a `.await` in the middle
    /// sound. Still no hand-rolled mutable variable in this function's own
    /// body — the combinator owns the threading either way.
    pub fn replay_then_tail(
        &self,
        task_id: &str,
        after_seq: u64,
    ) -> impl Stream<Item = Result<Bytes, Infallible>> {
        let broker = self.broker.clone();
        let task_id = task_id.to_string();
        let poll_interval = self.broker.limits().tail_poll_interval;
        let initial = TailState {
            last_seq: after_seq,
            caught_up: false,
            finished: false,
            checked_initial_truncation: false,
        };

        futures::stream::unfold(initial, move |mut state| {
            let broker = broker.clone();
            let task_id = task_id.clone();
            async move {
                tail_step(&broker, &task_id, &mut state, poll_interval)
                    .await
                    .map(|frames| (frames, state))
            }
        })
        .flat_map(|frames: Vec<Bytes>| futures::stream::iter(frames.into_iter().map(Ok)))
    }

    /// The `>= max` region's entry point — see the module docs on why this
    /// must *ensure* a marker exists (idempotent, re-checked every call)
    /// rather than fire once on `last_seq == max` and never again.
    async fn ensure_truncation_marker(
        &self,
        task_id: &str,
        last_seq: u64,
    ) -> Result<AppendOutcome, GatewayError> {
        match last_event_is_truncation_marker(&self.broker, task_id, last_seq).await {
            true => Ok(AppendOutcome::Truncated),
            false => self.append_truncation_marker(task_id).await,
        }
    }

    async fn current_last_seq(&self, task_id: &str) -> u64 {
        self.broker
            .get(task_id)
            .await
            .ok()
            .flatten()
            .map(|record| record.last_seq)
            .unwrap_or(0)
    }

    async fn append_frame(
        &self,
        task_id: &str,
        frame: &Bytes,
    ) -> Result<AppendOutcome, GatewayError> {
        let event = NewTaskEvent {
            timestamp: Utc::now(),
            event_type: FRAME_EVENT_TYPE.to_string(),
            details: json!({ "frame_b64": B64.encode(frame) }),
        };
        match self.broker.append_event(task_id, &event).await {
            Ok(seq) => Ok(AppendOutcome::Stored(seq)),
            Err(err) => self.on_append_failure(task_id, err).await,
        }
    }

    async fn append_truncation_marker(&self, task_id: &str) -> Result<AppendOutcome, GatewayError> {
        let event = NewTaskEvent {
            timestamp: Utc::now(),
            event_type: TRUNCATED_EVENT_TYPE.to_string(),
            details: json!({
                "reason": "max_events_per_task reached",
                "max_events_per_task": self.broker.limits().max_events_per_task,
            }),
        };
        match self.broker.append_event(task_id, &event).await {
            Ok(_seq) => Ok(AppendOutcome::Truncated),
            Err(err) => self.on_append_failure(task_id, err).await,
        }
    }

    /// Mode-dependent failure handling (spec §5.4) — see the module docs.
    async fn on_append_failure(
        &self,
        task_id: &str,
        err: synapse_task_store::TaskStoreError,
    ) -> Result<AppendOutcome, GatewayError> {
        match self.broker.mode() {
            TasksMode::Broker => {
                let _ = self.broker.mark_degraded(task_id).await;
                Err(GatewayError::TaskLogAppendFailed {
                    task_id: task_id.to_string(),
                    reason: err.to_string(),
                })
            }
            TasksMode::Mirror | TasksMode::Disabled => {
                self.metrics.task_write_dropped();
                Ok(AppendOutcome::Degraded)
            }
        }
    }
}

/// [`EventLog::replay_then_tail`]'s own cursor, threaded through its
/// `futures::stream::unfold` call rather than a loop variable owned by
/// that function: the last seq actually read (never a separately-tracked
/// `last_seq`, per
/// the brief's own warning about the replay-to-tail handover), whether the
/// most recent page came back shorter than [`REPLAY_PAGE_SIZE`] (meaning
/// this cursor has caught up to the live edge and should wait
/// `tail_poll_interval` before its next read rather than busy-poll),
/// whether the stream is finished (a truncation marker was just emitted, or
/// the task is terminal and there is nothing further to wait for), and
/// whether the one-time "is this log truncated at or before `after_seq`"
/// check (review round 1, Finding 6) has already run.
struct TailState {
    last_seq: u64,
    caught_up: bool,
    finished: bool,
    checked_initial_truncation: bool,
}

/// How many attempts [`retry_transient`] makes before giving up.
const TRANSIENT_READ_ATTEMPTS: u32 = 3;
/// The delay between [`retry_transient`]'s attempts.
const TRANSIENT_READ_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(20);

/// JSON-RPC error code [`store_unavailable_frame`] reports after
/// [`retry_transient`] exhausts its attempts — the fault-triggered
/// counterpart of [`TRUNCATION_GAP_JSONRPC_CODE`]'s cap-triggered one.
const STORE_UNAVAILABLE_JSONRPC_CODE: i64 = -32012;

/// Retries a store read up to [`TRANSIENT_READ_ATTEMPTS`] times, waiting
/// [`TRANSIENT_READ_RETRY_DELAY`] between attempts, collapsing every
/// failure into `Err(())` once exhausted — review round 1, Critical 2: a
/// transient fault must never be allowed to read as "nothing new" or "the
/// task is gone" the way a bare `.unwrap_or_default()` / `.ok().flatten()`
/// would; the caller's only job is to tell "exhausted" apart from
/// "succeeded", never to inspect *why* a `TaskStoreError` happened.
async fn retry_transient<T, F, Fut>(mut attempt: F) -> Result<T, ()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, synapse_task_store::TaskStoreError>>,
{
    for remaining in (0..TRANSIENT_READ_ATTEMPTS).rev() {
        match attempt().await {
            Ok(value) => return Ok(value),
            Err(_) if remaining > 0 => tokio::time::sleep(TRANSIENT_READ_RETRY_DELAY).await,
            Err(_) => return Err(()),
        }
    }
    Err(())
}

/// Whether the event at `last_seq` (the most recently appended one, by
/// definition) is already a truncation marker — read via
/// `TaskBroker::read_events` at `last_seq - 1` rather than, say, tracking
/// a local flag, for the same reason `EventLog::current_last_seq` itself
/// re-reads the store: a local flag would go stale the moment another
/// writer (Task 9's push-delivery events) appends anything else.
/// `last_seq == 0` (nothing appended yet) is defensively treated as "no
/// marker" without a store call, since `after_seq` has no valid
/// predecessor to ask the store about.
///
/// A free function (not an `EventLog` method) so it can be called from
/// outside `impl EventLog` — today only `EventLog::ensure_truncation_marker`'s
/// append-side check does. (Review round 2's replay-side check also
/// called this, on the theory that the marker is always the log's single
/// most recent entry; round 3, Item 1 found that false — see
/// [`truncated_at_or_before`]'s own docs — and replaced that call with a
/// cheaper, more robust check that does not depend on this function at
/// all.)
async fn last_event_is_truncation_marker(
    broker: &TaskBroker,
    task_id: &str,
    last_seq: u64,
) -> bool {
    let Some(after_seq) = last_seq.checked_sub(1) else {
        return false;
    };
    broker
        .read_events(task_id, after_seq, 1)
        .await
        .ok()
        .and_then(|events| events.into_iter().next())
        .is_some_and(|event| event.event_type == TRUNCATED_EVENT_TYPE)
}

/// Review round 1, Finding 6 (and two further fixes to it since): a
/// resubscribe whose `after_seq` is already at or past the point the
/// cap took effect would otherwise read nothing but empty pages forever
/// and close cleanly once the task goes terminal — a truncated task's
/// *empty* history served as though it were complete. Checked once,
/// before the main tail loop's own per-page detection ever gets a
/// chance to run (that per-page detection in [`translate_page`] remains
/// the only path for a marker that falls *inside* the replay window,
/// i.e. `after_seq` small enough that the real survivors preceding the
/// cap should still be delivered first — this function must say `false`
/// for that case, not pre-empt it).
///
/// Round 2, Critical: the first version of this function returned `true`
/// on finding a marker *anywhere* in the pages it scanned, without ever
/// comparing the marker's own seq to `after_seq` — every resubscribe
/// against any truncated task got the gap frame alone, survivors
/// dropped. Fixed (that round) by reading the task's current overall
/// `last_seq` and asking whether *that* position held the marker,
/// reasoning that the marker's own seq would then equal `last_seq`.
///
/// Round 3, Item 1: that reasoning assumed the marker is always the
/// log's single most recent entry. It is not: `PushDispatcher::record_push_event`
/// (Task 9) appends `push_delivery_exhausted`/`push_delivery_dropped`
/// directly via `TaskStore::append_event`, bypassing `EventLog`'s cap
/// path (and the marker) entirely, and these events share this task's
/// own seq sequence (module docs). A log ending `[…, marker @M,
/// push_delivery_exhausted @M+1]` has `last_seq == M+1`, whose own entry
/// is *not* the marker — the round-2 check read `false` for every
/// `after_seq`, so this function never reported the gap, and (because a
/// marker that precedes `after_seq` is never read into any page either)
/// neither did the per-page path: an empty history — or, for a
/// non-terminal task, a tail that never ends — presented as complete.
///
/// Fixed by using the cap condition itself,
/// `record.last_seq >= max_events_per_task`, as the truncation signal
/// instead of requiring the marker to be the last entry — the same
/// `get` already in hand makes this available at no extra cost, and it
/// is exactly the condition under which a marker was, or will
/// eventually be, ensured (`EventLog::ensure_truncation_marker`),
/// regardless of how many non-frame events land after it. The one
/// imprecision this accepts: a task whose *last-ever* frame happens to
/// land exactly on the cap, with nothing more ever sent (so no marker
/// is written either, since nothing ever attempts another frame after
/// it), reads as truncated when it is in fact complete — a conservative
/// false positive, never the dangerous false-negative direction a
/// marker-position check gets wrong.
async fn truncated_at_or_before(broker: &TaskBroker, task_id: &str, after_seq: u64) -> bool {
    let Some(record) = retry_transient(|| broker.get(task_id)).await.ok().flatten() else {
        return false;
    };
    let max_events = u64::from(broker.limits().max_events_per_task);
    record.last_seq >= max_events && after_seq >= max_events
}

/// One step of [`EventLog::replay_then_tail`]'s `unfold`: waits out
/// `poll_interval` only when the previous step already caught up to the
/// live edge (never before the very first read, so replay drains
/// immediately), reads the next page, translates/filters it into
/// forwardable SSE frames, and decides whether the stream is finished.
///
/// Returns `None` only once a previous step already set `state.finished` —
/// `Some` (even `Some(vec![])`, an empty page while still tailing) every
/// other time, so the outer stream keeps polling until that happens.
async fn tail_step(
    broker: &TaskBroker,
    task_id: &str,
    state: &mut TailState,
    poll_interval: std::time::Duration,
) -> Option<Vec<Bytes>> {
    if state.finished {
        return None;
    }

    if !state.checked_initial_truncation {
        state.checked_initial_truncation = true;
        if truncated_at_or_before(broker, task_id, state.last_seq).await {
            state.finished = true;
            return Some(vec![truncation_gap_frame()]);
        }
    }

    if state.caught_up {
        tokio::time::sleep(poll_interval).await;
    }

    // Review round 1, Critical 1: the record snapshot is read *before*
    // the page, not after. The live writer always appends a frame, then —
    // only once that append has durably landed — applies the resulting
    // state transition (`A2aSseStream::spawn_persist` in `a2a_proxy.rs`:
    // `event_log.append_then_forward(...).await` strictly precedes
    // `lifecycle.apply(...)`), so "the record read at time T shows
    // terminal" implies every frame that will ever be appended was
    // already appended before T. Taking this snapshot first means the
    // page read below — which runs strictly after it — is guaranteed, by
    // the store's own read-your-writes guarantee (spec §5.15 guarantee
    // 4), to see every frame a terminal snapshot could possibly be
    // reporting on. A snapshot that still reads non-terminal here simply
    // means this step does not finish yet — never a lost frame, only one
    // extra, harmless round trip before a later step's fresher snapshot
    // does see terminal.
    let record = match retry_transient(|| broker.get(task_id)).await {
        Ok(record) => record,
        Err(()) => {
            state.finished = true;
            return Some(vec![store_unavailable_frame()]);
        }
    };

    // Review round 1, Critical 2: a transient fault on this read must
    // never be allowed to read as "caught up, nothing new" — `handle_
    // broker_resubscribe` has already proven this task exists before
    // `replay_then_tail` is ever constructed, so a failure here is
    // unambiguously a fault, never an absence.
    let page =
        match retry_transient(|| broker.read_events(task_id, state.last_seq, REPLAY_PAGE_SIZE))
            .await
        {
            Ok(page) => page,
            Err(()) => {
                state.finished = true;
                return Some(vec![store_unavailable_frame()]);
            }
        };

    state.caught_up = page.len() < REPLAY_PAGE_SIZE;
    if let Some(last) = page.last() {
        state.last_seq = last.seq;
    }

    // Review round 2, Important: the snapshot above is taken *before* the
    // page read now (Critical 1), which widens the window in which it can
    // still read `upstream_task_id: None` for a task whose upstream id is
    // only just now being learned — `set_upstream_task_id` is written
    // inside the live writer's own lifecycle work, strictly *after* that
    // same first frame's append (`a2a_proxy.rs`'s `LifecycleWork::apply`),
    // so an early snapshot can race it. Left alone, that would translate
    // this page's frames with `upstream_id: None` — a no-op
    // (`rewrite_outbound`) that hands the client the upstream agent's own
    // id. The early snapshot stays authoritative for the termination
    // decision below (that is Critical 1's own fix); translation gets a
    // fresh re-read — strictly after the page, so it has had the most
    // possible time to observe the write — whenever the early snapshot
    // came back empty and there is actually a non-empty page to translate.
    // Review round 3, Item 2: an exhausted re-read must never collapse
    // into `None` (`.ok().flatten()`) here either — that would translate
    // this page with `upstream_id: None`, which is a no-op
    // (`rewrite_outbound`) that hands the client the raw upstream id,
    // the exact thing this whole replay path exists to prevent. Routed
    // the same way Critical 2 routes every other exhausted read in this
    // function: one explicit `-32012` frame, stream ends.
    let upstream_id = match record.as_ref().and_then(|r| r.upstream_task_id.clone()) {
        Some(id) => Some(id),
        None if !page.is_empty() => match retry_transient(|| broker.get(task_id)).await {
            Ok(fresh) => fresh.and_then(|r| r.upstream_task_id),
            Err(()) => {
                state.finished = true;
                return Some(vec![store_unavailable_frame()]);
            }
        },
        None => None,
    };
    let frames = translate_page(&page, task_id, upstream_id.as_deref());
    let truncated = page.iter().any(|e| e.event_type == TRUNCATED_EVENT_TYPE);

    state.finished =
        truncated || (state.caught_up && record.map(|r| r.state.is_terminal()).unwrap_or(true));

    Some(frames)
}

/// The explicit "a fault happened; this replay could not continue" signal
/// (review round 1, Critical 2) — the fault-triggered counterpart of
/// [`truncation_gap_frame`]'s cap-triggered one. Emitted, and the stream
/// ended, only after [`retry_transient`] has exhausted its attempts.
fn store_unavailable_frame() -> Bytes {
    let payload = json!({
        "jsonrpc": "2.0",
        "id": Value::Null,
        "error": {
            "code": STORE_UNAVAILABLE_JSONRPC_CODE,
            "message": "task event log unavailable; replay could not continue",
        },
    });
    Bytes::from(format!("data: {payload}\n\n"))
}

/// Translates one page of raw [`TaskEvent`]s into forwardable SSE frames:
/// a [`FRAME_EVENT_TYPE`] event becomes its id-translated frame; the
/// [`TRUNCATED_EVENT_TYPE`] marker (at most one, always last — see the
/// module docs) becomes one synthesized gap frame, and nothing in the page
/// after it is considered; every other event type (Task 9's
/// `push_delivery_*` events among them) is dropped — the replay must
/// distinguish frames from the log's other entries, never forward them to
/// the client as though they were SSE data.
///
/// This is the *only* place a marker inside the replay window — one a
/// page starting after `after_seq` actually reads — is ever turned into
/// the gap frame; the survivors before it in this same page must reach
/// the client first. [`truncated_at_or_before`] is the other half of
/// truncation handling, for the case where `after_seq` is already past
/// where the cap took effect (nothing left in any page for this
/// function to ever see); see that function's own docs for exactly how
/// the two divide the work and why neither may pre-empt the other.
fn translate_page(page: &[TaskEvent], synapse_id: &str, upstream_id: Option<&str>) -> Vec<Bytes> {
    page.iter()
        .scan(false, |truncated_seen, event| {
            if *truncated_seen {
                return None;
            }
            if event.event_type == TRUNCATED_EVENT_TYPE {
                *truncated_seen = true;
            }
            Some(event)
        })
        .filter_map(|event| match event.event_type.as_str() {
            FRAME_EVENT_TYPE => {
                decode_frame(event).map(|raw| translate_frame(&raw, synapse_id, upstream_id))
            }
            TRUNCATED_EVENT_TYPE => Some(truncation_gap_frame()),
            _ => None,
        })
        .collect()
}

/// Base64-decodes a [`FRAME_EVENT_TYPE`] event's `details.frame_b64` back
/// into the exact raw SSE bytes a client would have been forwarded
/// (`append_frame`'s own encoding). `None` for anything malformed — never
/// reachable for an event this module itself wrote, but a replay reading
/// back untrusted-by-construction stored data must not panic on it.
fn decode_frame(event: &TaskEvent) -> Option<Bytes> {
    event
        .details
        .get("frame_b64")?
        .as_str()
        .and_then(|b64| B64.decode(b64).ok())
        .map(Bytes::from)
}

/// Replaces the upstream agent's own task id with `synapse_id` in one raw
/// SSE frame (spec §5.6). Originally written for the *replay* path (Task 11
/// gap 1), where it is acute because the client is resubscribing with the
/// Synapse id it was given and must never see a different one come back.
/// Task 12 (gap 2) closes the matching live-path hole by reusing this exact
/// function — not a second translator — from
/// `a2a_proxy::A2aSseStream::translate_outbound`, so a frame reaching the
/// client live and the same frame reaching it via a later replay are
/// translated identically.
///
/// Review round 1, Finding 5: rewrites only the frame's `data:` payload in
/// place — every other SSE line (`event:`, `id:`, `retry:`, a comment
/// line, and the delimiter itself) is carried through byte-for-byte
/// unchanged. The first version of this function discarded everything but
/// the `data:` line(s) by reconstructing the whole frame as a single
/// `data: {json}\n\n` block, silently dropping a named `event:` line the
/// live path would have forwarded verbatim (`feed_chunk` persists whole
/// frames) — a client dispatching via `addEventListener('status-update')`
/// rather than `onmessage` would receive nothing from a replay of a
/// named-event stream. A frame this module itself never wrote
/// (unparseable as a JSON-RPC `data:` payload) passes through entirely
/// unchanged rather than inventing a translation.
pub(crate) fn translate_frame(raw: &[u8], synapse_id: &str, upstream_id: Option<&str>) -> Bytes {
    let Ok(text) = std::str::from_utf8(raw) else {
        return Bytes::copy_from_slice(raw);
    };
    let Some(mut envelope) = parse_sse_envelope(raw) else {
        return Bytes::copy_from_slice(raw);
    };
    if let Some(result) = envelope.get_mut("result") {
        rewrite_outbound(result, synapse_id, upstream_id);
    }
    let rewritten = envelope.to_string();

    let mut out = String::with_capacity(raw.len() + rewritten.len());
    let mut replaced = false;
    for line in text.split_inclusive('\n') {
        let (content, terminator) = split_line_terminator(line);
        let is_data_line = content == "data" || content.starts_with("data:");
        if !is_data_line {
            out.push_str(line);
            continue;
        }
        if !replaced {
            replaced = true;
            out.push_str("data: ");
            out.push_str(&rewritten);
            out.push_str(terminator);
        }
        // A multi-line `data:` payload's later lines were already folded
        // into `rewritten` above (`parse_sse_envelope` joins every
        // `data:` line before parsing) — dropped here rather than
        // re-emitted as stale, untranslated fragments.
    }

    if replaced {
        Bytes::from(out)
    } else {
        Bytes::copy_from_slice(raw)
    }
}

/// Splits one `split_inclusive('\n')` line into its content and the exact
/// terminator it carried (`"\r\n"`, `"\n"`, or `""` for a final line with
/// none) — [`translate_frame`]'s own line-by-line reconstruction needs to
/// put back precisely what it took off, never assume every line in this
/// crate's own SSE framing ends the same way another's does.
fn split_line_terminator(line: &str) -> (&str, &str) {
    line.strip_suffix("\r\n")
        .map(|stripped| (stripped, "\r\n"))
        .or_else(|| line.strip_suffix('\n').map(|stripped| (stripped, "\n")))
        .unwrap_or((line, ""))
}

/// Extracts the full JSON-RPC envelope from one already-delimited SSE
/// frame's `data:` line(s) — the replay-path counterpart of
/// `a2a_proxy.rs`'s own `parse_sse_result`, duplicated rather than shared
/// across the two modules (this one needs the whole envelope to rewrite in
/// place; that one only ever needed `.get("result")`) since `events.rs`
/// sits below `a2a_proxy.rs` in this crate's dependency direction and must
/// not depend on it.
///
/// `pub(crate)` (Task 18): `tasks::reaper`'s one-shot re-attach drains a
/// buffered upstream response the same way a replay drains a stored page —
/// parse the envelope, read `result`, hand it to `derive_event_from_envelope`
/// — so it reuses this parser rather than growing a third copy.
pub(crate) fn parse_sse_envelope(raw: &[u8]) -> Option<Value> {
    let text = String::from_utf8_lossy(raw);
    let data_lines: Vec<&str> = text
        .split('\n')
        .filter_map(|raw_line| {
            let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
            line.strip_prefix("data:")
                .map(|rest| rest.strip_prefix(' ').unwrap_or(rest))
                .or(if line == "data" { Some("") } else { None })
        })
        .collect();
    if data_lines.is_empty() {
        return None;
    }
    serde_json::from_str(data_lines.join("\n").trim()).ok()
}

/// The synthesized SSE frame a replay emits in place of
/// [`TRUNCATED_EVENT_TYPE`]'s marker — the explicit gap report the module
/// docs require, never a silent stop short of the full history. Carries no
/// JSON-RPC request `id` (`replay_then_tail` is never handed the
/// `tasks/resubscribe` call's own `rpc_id`, only `task_id`/`after_seq`):
/// the client's own retry/error handling keys off `error.code`, not `id`,
/// for a gap report with no corresponding request to echo.
fn truncation_gap_frame() -> Bytes {
    let payload = json!({
        "jsonrpc": "2.0",
        "id": Value::Null,
        "error": {
            "code": TRUNCATION_GAP_JSONRPC_CODE,
            "message": "task event log truncated; replay is incomplete",
        },
    });
    Bytes::from(format!("data: {payload}\n\n"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tasks::machine::NewTask;
    use crate::tasks::TaskLimits;
    use std::collections::HashMap;
    use std::time::Duration;
    use synapse_task_store::{
        LeaseClaim, ParkedRequest, PushConfig, TaskEvent, TaskRecord, TaskState, TaskStore,
        TaskStoreError,
    };

    /// A minimal standalone `TaskStore` that supports exactly what these
    /// tests need (`create`, `get`, `mark_degraded`) and unconditionally
    /// fails `append_event` — for exercising the mode-dependent failure
    /// handling without needing a real backend's own failure-injection
    /// hooks. Every other method is unreachable from these tests and
    /// returns `TaskStoreError::Backend` if ever called.
    #[derive(Default)]
    struct AppendFailsStore {
        tasks: parking_lot::RwLock<HashMap<String, TaskRecord>>,
    }

    #[async_trait::async_trait]
    impl TaskStore for AppendFailsStore {
        async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
            self.tasks
                .write()
                .insert(record.task_id.clone(), record.clone());
            Ok(())
        }
        async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
            Ok(self.tasks.read().get(task_id).cloned())
        }
        async fn transition(
            &self,
            _task_id: &str,
            _to: TaskState,
            _reason: Option<&str>,
        ) -> Result<TaskRecord, TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
            let mut tasks = self.tasks.write();
            let record = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
            record.degraded = true;
            Ok(record.clone())
        }
        async fn append_event(
            &self,
            _task_id: &str,
            _event: &NewTaskEvent,
        ) -> Result<u64, TaskStoreError> {
            Err(TaskStoreError::Backend("injected append failure".into()))
        }
        async fn read_events(
            &self,
            _task_id: &str,
            _after_seq: u64,
            _limit: usize,
        ) -> Result<Vec<TaskEvent>, TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn claim_lease(
            &self,
            _task_id: &str,
            _owner: &str,
            _expected: Option<&str>,
            _ttl: Duration,
        ) -> Result<LeaseClaim, TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn heartbeat(
            &self,
            _task_id: &str,
            _owner: &str,
            _ttl: Duration,
        ) -> Result<(), TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn release_lease(
            &self,
            _task_id: &str,
            _owner: &str,
        ) -> Result<bool, TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn expired_leases(&self, _limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
            Ok(Vec::new())
        }
        async fn park(
            &self,
            _task_id: &str,
            _request: &ParkedRequest,
        ) -> Result<(), TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn take_parked(
            &self,
            _task_id: &str,
        ) -> Result<Option<ParkedRequest>, TaskStoreError> {
            Ok(None)
        }
        async fn list(
            &self,
            _filter: &synapse_task_store::TaskListFilter,
        ) -> Result<Vec<synapse_task_store::TaskListRow>, TaskStoreError> {
            Ok(Vec::new())
        }
        async fn set_push_config(
            &self,
            _task_id: &str,
            _cfg: &PushConfig,
        ) -> Result<(), TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn push_configs(&self, _task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
            Ok(Vec::new())
        }
        async fn delete_push_config(
            &self,
            _task_id: &str,
            _config_id: &str,
        ) -> Result<bool, TaskStoreError> {
            Ok(false)
        }
        async fn add_usage(
            &self,
            _task_id: &str,
            _input: u64,
            _output: u64,
            _cost_usd: f64,
        ) -> Result<(), TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn set_upstream_task_id(
            &self,
            _task_id: &str,
            _upstream_task_id: &str,
        ) -> Result<(), TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        fn supports_broker_mode(&self) -> bool {
            true
        }
        fn backend_name(&self) -> &'static str {
            "append-fails-test-double"
        }
    }

    async fn new_task(broker: &TaskBroker) -> String {
        broker
            .create(NewTask {
                agent_id: "agent".into(),
                tenant: "tenant".into(),
                workspace: None,
                user: None,
                context_id: None,
            })
            .await
            .unwrap()
            .task_id
    }

    fn limits_with_cap(cap: u32) -> TaskLimits {
        TaskLimits {
            max_events_per_task: cap,
            ..TaskLimits::default()
        }
    }

    #[tokio::test]
    async fn stores_sequential_frames_and_returns_their_seq() {
        let store: Arc<dyn TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Broker,
            TaskLimits::default(),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker, Arc::new(GatewayMetrics::default()));

        let first = log
            .append_then_forward(&task_id, &Bytes::from_static(b"data: 1\n\n"))
            .await
            .unwrap();
        let second = log
            .append_then_forward(&task_id, &Bytes::from_static(b"data: 2\n\n"))
            .await
            .unwrap();
        assert_eq!(first, AppendOutcome::Stored(1));
        assert_eq!(second, AppendOutcome::Stored(2));

        let events = store.read_events(&task_id, 0, 10).await.unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event_type, FRAME_EVENT_TYPE);
    }

    #[tokio::test]
    async fn broker_mode_append_failure_marks_degraded_and_errors() {
        let store: Arc<dyn TaskStore> = Arc::new(AppendFailsStore::default());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Broker,
            TaskLimits::default(),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker, Arc::new(GatewayMetrics::default()));

        let result = log
            .append_then_forward(&task_id, &Bytes::from_static(b"data: x\n\n"))
            .await;
        assert!(matches!(
            result,
            Err(GatewayError::TaskLogAppendFailed { .. })
        ));
        let record = store.get(&task_id).await.unwrap().unwrap();
        assert!(record.degraded);
    }

    #[tokio::test]
    async fn mirror_mode_append_failure_returns_degraded_outcome_not_err() {
        let store: Arc<dyn TaskStore> = Arc::new(AppendFailsStore::default());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Mirror,
            TaskLimits::default(),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker, Arc::new(GatewayMetrics::default()));

        let result = log
            .append_then_forward(&task_id, &Bytes::from_static(b"data: x\n\n"))
            .await;
        assert_eq!(result.unwrap(), AppendOutcome::Degraded);
        let record = store.get(&task_id).await.unwrap().unwrap();
        assert!(
            !record.degraded,
            "Mirror must never mark degraded on a dropped write"
        );
    }

    #[tokio::test]
    async fn cap_reached_writes_exactly_one_truncation_marker() {
        let store: Arc<dyn TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Broker,
            limits_with_cap(3),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker, Arc::new(GatewayMetrics::default()));

        let mut outcomes = Vec::new();
        for i in 0..6u32 {
            outcomes.push(
                log.append_then_forward(&task_id, &Bytes::from(format!("data: {i}\n\n")))
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(
            outcomes,
            vec![
                AppendOutcome::Stored(1),
                AppendOutcome::Stored(2),
                AppendOutcome::Stored(3),
                AppendOutcome::Truncated,
                AppendOutcome::Truncated,
                AppendOutcome::Truncated,
            ]
        );

        let events = store.read_events(&task_id, 0, 100).await.unwrap();
        assert_eq!(events.len(), 4, "3 frames + exactly one truncation marker");
        assert_eq!(events[3].event_type, TRUNCATED_EVENT_TYPE);
        assert_eq!(
            events
                .iter()
                .filter(|e| e.event_type == TRUNCATED_EVENT_TYPE)
                .count(),
            1
        );

        let record = store.get(&task_id).await.unwrap().unwrap();
        assert!(
            !record.degraded,
            "truncation is an expected limit, not a fault"
        );
    }

    /// Regression for the CRITICAL finding on review round 1: an
    /// out-of-band event (standing in for Task 9's `push_delivery_*`
    /// events, which share this task's own seq sequence) lands exactly
    /// when `last_seq == max`, stepping `last_seq` to `max + 1` without
    /// ever going through `append_then_forward`'s own boundary. The next
    /// frame must still get a marker — never silently skip it because
    /// `last_seq` has already overshot `max` by the time this call sees it.
    #[tokio::test]
    async fn cap_boundary_skipped_by_an_intervening_event_still_gets_a_marker() {
        let store: Arc<dyn TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Broker,
            limits_with_cap(3),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker.clone(), Arc::new(GatewayMetrics::default()));

        // Reach the cap exactly (seq 1..=3), then let an out-of-band event
        // (not through `EventLog` at all, exactly like Task 9's push
        // delivery) land at seq 4 — `last_seq` is now `max + 1`, past the
        // one boundary value a naive `Equal` check would have caught.
        for i in 0..3u32 {
            log.append_then_forward(&task_id, &Bytes::from(format!("data: {i}\n\n")))
                .await
                .unwrap();
        }
        broker
            .append_event(
                &task_id,
                &NewTaskEvent {
                    timestamp: Utc::now(),
                    event_type: "push_delivery_exhausted".to_string(),
                    details: json!({}),
                },
            )
            .await
            .unwrap();

        let outcome = log
            .append_then_forward(&task_id, &Bytes::from_static(b"data: late\n\n"))
            .await
            .unwrap();
        assert_eq!(outcome, AppendOutcome::Truncated);

        let events = store.read_events(&task_id, 0, 100).await.unwrap();
        // 3 frames + the intervening push-delivery event + exactly one
        // truncation marker, appended now despite `last_seq` already
        // having overshot `max_events_per_task` before this call started.
        assert_eq!(events.len(), 5);
        assert_eq!(events.last().unwrap().event_type, TRUNCATED_EVENT_TYPE);

        // A second call after the marker exists must not write a second one.
        let second = log
            .append_then_forward(&task_id, &Bytes::from_static(b"data: later\n\n"))
            .await
            .unwrap();
        assert_eq!(second, AppendOutcome::Truncated);
        let events_after = store.read_events(&task_id, 0, 100).await.unwrap();
        assert_eq!(
            events_after.len(),
            5,
            "no second truncation marker is ever written"
        );
    }

    // -----------------------------------------------------------------
    // Task 11 review round 1: `tail_step` regressions.
    // -----------------------------------------------------------------

    /// Wraps a real `TaskStore`; its `get` call, the *first* time it is
    /// asked about an armed task id, captures a pre-race snapshot from
    /// `inner` to return, then — as a side effect, still inside that same
    /// `get` call, so it has durably landed on `inner` by the time this
    /// call returns — appends the armed frame and transitions the task to
    /// `Completed`. This deterministically reproduces Critical 1 (review
    /// round 1): "the live writer's terminal transition lands in the
    /// window between this step's record snapshot and its page read,"
    /// without depending on real concurrency or timing.
    struct RaceOnFirstGetStore {
        inner: Arc<dyn TaskStore>,
        armed: parking_lot::Mutex<Option<(String, Value)>>,
        fired: std::sync::atomic::AtomicBool,
    }

    impl RaceOnFirstGetStore {
        fn new(inner: Arc<dyn TaskStore>) -> Self {
            Self {
                inner,
                armed: parking_lot::Mutex::new(None),
                fired: std::sync::atomic::AtomicBool::new(false),
            }
        }

        fn arm(&self, task_id: String, frame_payload: Value) {
            *self.armed.lock() = Some((task_id, frame_payload));
        }
    }

    #[async_trait::async_trait]
    impl TaskStore for RaceOnFirstGetStore {
        async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
            self.inner.create(record).await
        }
        async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
            let pre_race = self.inner.get(task_id).await?;

            let matches_armed_target = self
                .armed
                .lock()
                .as_ref()
                .is_some_and(|(id, _)| id == task_id);
            let should_race =
                matches_armed_target && !self.fired.swap(true, std::sync::atomic::Ordering::SeqCst);

            if should_race {
                let payload = self.armed.lock().as_ref().unwrap().1.clone();
                let frame = format!("data: {payload}\n\n");
                self.inner
                    .append_event(
                        task_id,
                        &NewTaskEvent {
                            timestamp: Utc::now(),
                            event_type: FRAME_EVENT_TYPE.to_string(),
                            details: json!({ "frame_b64": B64.encode(frame.as_bytes()) }),
                        },
                    )
                    .await?;
                self.inner
                    .transition(task_id, TaskState::Completed, None)
                    .await?;
            }

            Ok(pre_race)
        }
        async fn transition(
            &self,
            task_id: &str,
            to: TaskState,
            reason: Option<&str>,
        ) -> Result<TaskRecord, TaskStoreError> {
            self.inner.transition(task_id, to, reason).await
        }
        async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
            self.inner.mark_degraded(task_id).await
        }
        async fn append_event(
            &self,
            task_id: &str,
            event: &NewTaskEvent,
        ) -> Result<u64, TaskStoreError> {
            self.inner.append_event(task_id, event).await
        }
        async fn read_events(
            &self,
            task_id: &str,
            after_seq: u64,
            limit: usize,
        ) -> Result<Vec<TaskEvent>, TaskStoreError> {
            self.inner.read_events(task_id, after_seq, limit).await
        }
        async fn claim_lease(
            &self,
            task_id: &str,
            owner: &str,
            expected: Option<&str>,
            ttl: Duration,
        ) -> Result<LeaseClaim, TaskStoreError> {
            self.inner.claim_lease(task_id, owner, expected, ttl).await
        }
        async fn heartbeat(
            &self,
            task_id: &str,
            owner: &str,
            ttl: Duration,
        ) -> Result<(), TaskStoreError> {
            self.inner.heartbeat(task_id, owner, ttl).await
        }
        async fn release_lease(&self, task_id: &str, owner: &str) -> Result<bool, TaskStoreError> {
            self.inner.release_lease(task_id, owner).await
        }
        async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
            self.inner.expired_leases(limit).await
        }
        async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
            self.inner.park(task_id, request).await
        }
        async fn take_parked(
            &self,
            task_id: &str,
        ) -> Result<Option<ParkedRequest>, TaskStoreError> {
            self.inner.take_parked(task_id).await
        }
        async fn list(
            &self,
            filter: &synapse_task_store::TaskListFilter,
        ) -> Result<Vec<synapse_task_store::TaskListRow>, TaskStoreError> {
            self.inner.list(filter).await
        }
        async fn set_push_config(
            &self,
            task_id: &str,
            cfg: &PushConfig,
        ) -> Result<(), TaskStoreError> {
            self.inner.set_push_config(task_id, cfg).await
        }
        async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
            self.inner.push_configs(task_id).await
        }
        async fn delete_push_config(
            &self,
            task_id: &str,
            config_id: &str,
        ) -> Result<bool, TaskStoreError> {
            self.inner.delete_push_config(task_id, config_id).await
        }
        async fn add_usage(
            &self,
            task_id: &str,
            input: u64,
            output: u64,
            cost_usd: f64,
        ) -> Result<(), TaskStoreError> {
            self.inner.add_usage(task_id, input, output, cost_usd).await
        }
        async fn set_upstream_task_id(
            &self,
            task_id: &str,
            upstream_task_id: &str,
        ) -> Result<(), TaskStoreError> {
            self.inner
                .set_upstream_task_id(task_id, upstream_task_id)
                .await
        }
        fn supports_broker_mode(&self) -> bool {
            self.inner.supports_broker_mode()
        }
        fn backend_name(&self) -> &'static str {
            "race-on-first-get-test-double"
        }
    }

    /// Critical 1 (review round 1): with the fix (the record snapshot read
    /// *before* the page, not after), a terminal transition that races to
    /// land exactly inside this one `get` call must never cost the final
    /// frame — at worst, one harmless extra round trip before a later
    /// step's fresher snapshot sees `Completed`.
    ///
    /// Mutation check: reverting to the pre-fix order (page read, *then*
    /// record read) makes this test fail — see the Task 11 fix report for
    /// the pasted failure.
    #[tokio::test]
    async fn tail_step_sees_the_final_frame_even_when_its_terminal_transition_races_the_record_snapshot(
    ) {
        let inner: Arc<dyn TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let race_store = Arc::new(RaceOnFirstGetStore::new(inner.clone()));
        let broker = Arc::new(TaskBroker::new(
            race_store.clone() as Arc<dyn TaskStore>,
            TasksMode::Broker,
            TaskLimits::default(),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker.clone(), Arc::new(GatewayMetrics::default()));
        log.append_then_forward(&task_id, &Bytes::from_static(b"data: {\"n\":1}\n\n"))
            .await
            .unwrap();

        race_store.arm(task_id.clone(), json!({ "n": 2 }));

        let mut state = TailState {
            last_seq: 0,
            caught_up: false,
            finished: false,
            checked_initial_truncation: true,
        };
        let frames = tail_step(&broker, &task_id, &mut state, Duration::from_millis(5))
            .await
            .expect("tail_step must still return frames while racing, not bail out");

        let texts: Vec<String> = frames
            .iter()
            .map(|b| String::from_utf8_lossy(b).to_string())
            .collect();
        assert!(texts.iter().any(|t| t.contains(r#""n":1"#)), "{texts:?}");
        assert!(
            texts.iter().any(|t| t.contains(r#""n":2"#)),
            "the frame appended during the record snapshot's own race window \
             must not be lost: {texts:?}"
        );
    }

    /// Wraps a real `TaskStore`; its `get` call, the *first* time it is
    /// asked about an armed task id, captures a pre-race snapshot (whose
    /// `upstream_task_id` is still `None`) to return, then — as a side
    /// effect, still inside that same call, so it has durably landed by
    /// the time this call returns — learns and persists the upstream id
    /// on the *inner* store. Review round 2, Important: Critical 1's own
    /// fix moved the record snapshot earlier (before the page read), which
    /// widens the window in which that snapshot can still show `None` for
    /// a task whose upstream id a concurrent writer is only just now
    /// learning. This reproduces exactly that race, deterministically.
    struct LearnsUpstreamIdOnFirstGetStore {
        inner: Arc<dyn TaskStore>,
        armed: parking_lot::Mutex<Option<(String, String)>>,
        fired: std::sync::atomic::AtomicBool,
    }

    impl LearnsUpstreamIdOnFirstGetStore {
        fn new(inner: Arc<dyn TaskStore>) -> Self {
            Self {
                inner,
                armed: parking_lot::Mutex::new(None),
                fired: std::sync::atomic::AtomicBool::new(false),
            }
        }

        fn arm(&self, task_id: String, upstream_id: String) {
            *self.armed.lock() = Some((task_id, upstream_id));
        }
    }

    #[async_trait::async_trait]
    impl TaskStore for LearnsUpstreamIdOnFirstGetStore {
        async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
            self.inner.create(record).await
        }
        async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
            let pre_race = self.inner.get(task_id).await?;

            let matches_armed_target = self
                .armed
                .lock()
                .as_ref()
                .is_some_and(|(id, _)| id == task_id);
            let should_race =
                matches_armed_target && !self.fired.swap(true, std::sync::atomic::Ordering::SeqCst);

            if should_race {
                let upstream_id = self.armed.lock().as_ref().unwrap().1.clone();
                self.inner
                    .set_upstream_task_id(task_id, &upstream_id)
                    .await?;
            }

            Ok(pre_race)
        }
        async fn transition(
            &self,
            task_id: &str,
            to: TaskState,
            reason: Option<&str>,
        ) -> Result<TaskRecord, TaskStoreError> {
            self.inner.transition(task_id, to, reason).await
        }
        async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
            self.inner.mark_degraded(task_id).await
        }
        async fn append_event(
            &self,
            task_id: &str,
            event: &NewTaskEvent,
        ) -> Result<u64, TaskStoreError> {
            self.inner.append_event(task_id, event).await
        }
        async fn read_events(
            &self,
            task_id: &str,
            after_seq: u64,
            limit: usize,
        ) -> Result<Vec<TaskEvent>, TaskStoreError> {
            self.inner.read_events(task_id, after_seq, limit).await
        }
        async fn claim_lease(
            &self,
            task_id: &str,
            owner: &str,
            expected: Option<&str>,
            ttl: Duration,
        ) -> Result<LeaseClaim, TaskStoreError> {
            self.inner.claim_lease(task_id, owner, expected, ttl).await
        }
        async fn heartbeat(
            &self,
            task_id: &str,
            owner: &str,
            ttl: Duration,
        ) -> Result<(), TaskStoreError> {
            self.inner.heartbeat(task_id, owner, ttl).await
        }
        async fn release_lease(&self, task_id: &str, owner: &str) -> Result<bool, TaskStoreError> {
            self.inner.release_lease(task_id, owner).await
        }
        async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
            self.inner.expired_leases(limit).await
        }
        async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
            self.inner.park(task_id, request).await
        }
        async fn take_parked(
            &self,
            task_id: &str,
        ) -> Result<Option<ParkedRequest>, TaskStoreError> {
            self.inner.take_parked(task_id).await
        }
        async fn list(
            &self,
            filter: &synapse_task_store::TaskListFilter,
        ) -> Result<Vec<synapse_task_store::TaskListRow>, TaskStoreError> {
            self.inner.list(filter).await
        }
        async fn set_push_config(
            &self,
            task_id: &str,
            cfg: &PushConfig,
        ) -> Result<(), TaskStoreError> {
            self.inner.set_push_config(task_id, cfg).await
        }
        async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
            self.inner.push_configs(task_id).await
        }
        async fn delete_push_config(
            &self,
            task_id: &str,
            config_id: &str,
        ) -> Result<bool, TaskStoreError> {
            self.inner.delete_push_config(task_id, config_id).await
        }
        async fn add_usage(
            &self,
            task_id: &str,
            input: u64,
            output: u64,
            cost_usd: f64,
        ) -> Result<(), TaskStoreError> {
            self.inner.add_usage(task_id, input, output, cost_usd).await
        }
        async fn set_upstream_task_id(
            &self,
            task_id: &str,
            upstream_task_id: &str,
        ) -> Result<(), TaskStoreError> {
            self.inner
                .set_upstream_task_id(task_id, upstream_task_id)
                .await
        }
        fn supports_broker_mode(&self) -> bool {
            self.inner.supports_broker_mode()
        }
        fn backend_name(&self) -> &'static str {
            "learns-upstream-id-on-first-get-test-double"
        }
    }

    /// Review round 2, Important: translation must not use a stale
    /// `None` upstream id just because the record snapshot taken for the
    /// termination decision happened to race a concurrent writer that
    /// was only just learning it — the page being translated right now
    /// already contains the very frame that teaches that id.
    ///
    /// Mutation check: translating straight from the early snapshot's
    /// `upstream_id` (no re-read) makes this test fail — see the Task 11
    /// fix report for the pasted output.
    #[tokio::test]
    async fn tail_step_translates_the_page_even_when_the_upstream_id_is_learned_between_the_snapshot_and_the_page_read(
    ) {
        let inner: Arc<dyn TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let race_store = Arc::new(LearnsUpstreamIdOnFirstGetStore::new(inner.clone()));
        let broker = Arc::new(TaskBroker::new(
            race_store.clone() as Arc<dyn TaskStore>,
            TasksMode::Broker,
            TaskLimits::default(),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker.clone(), Arc::new(GatewayMetrics::default()));
        log.append_then_forward(
            &task_id,
            &Bytes::from_static(
                b"data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"id\":\"upstream-xyz\",\"status\":{\"state\":\"working\"}}}\n\n",
            ),
        )
        .await
        .unwrap();

        race_store.arm(task_id.clone(), "upstream-xyz".to_string());

        let mut state = TailState {
            last_seq: 0,
            caught_up: false,
            finished: false,
            checked_initial_truncation: true,
        };
        let frames = tail_step(&broker, &task_id, &mut state, Duration::from_millis(5))
            .await
            .expect("tail_step must still return the frame while the id is being learned");

        assert_eq!(frames.len(), 1, "{frames:?}");
        let text = String::from_utf8_lossy(&frames[0]);
        assert!(
            text.contains(&task_id),
            "the frame must carry the Synapse id once the upstream id is known: {text}"
        );
        assert!(
            !text.contains("upstream-xyz"),
            "the frame must never carry the raw upstream id just because the \
             termination snapshot raced the write that taught it: {text}"
        );
    }

    /// Wraps a real `TaskStore` whose `read_events` fails exactly
    /// `failures_remaining` times before passing every subsequent call
    /// straight through — for proving [`retry_transient`]'s bounded retry
    /// actually recovers from a transient fault rather than needing one.
    struct FlakyReadEventsStore {
        inner: Arc<dyn TaskStore>,
        failures_remaining: std::sync::atomic::AtomicU64,
    }

    #[async_trait::async_trait]
    impl TaskStore for FlakyReadEventsStore {
        async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
            self.inner.create(record).await
        }
        async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
            self.inner.get(task_id).await
        }
        async fn transition(
            &self,
            task_id: &str,
            to: TaskState,
            reason: Option<&str>,
        ) -> Result<TaskRecord, TaskStoreError> {
            self.inner.transition(task_id, to, reason).await
        }
        async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
            self.inner.mark_degraded(task_id).await
        }
        async fn append_event(
            &self,
            task_id: &str,
            event: &NewTaskEvent,
        ) -> Result<u64, TaskStoreError> {
            self.inner.append_event(task_id, event).await
        }
        async fn read_events(
            &self,
            task_id: &str,
            after_seq: u64,
            limit: usize,
        ) -> Result<Vec<TaskEvent>, TaskStoreError> {
            let still_failing = self
                .failures_remaining
                .fetch_update(
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                    |n| n.checked_sub(1),
                )
                .is_ok();
            if still_failing {
                return Err(TaskStoreError::Backend(
                    "injected transient read failure".into(),
                ));
            }
            self.inner.read_events(task_id, after_seq, limit).await
        }
        async fn claim_lease(
            &self,
            task_id: &str,
            owner: &str,
            expected: Option<&str>,
            ttl: Duration,
        ) -> Result<LeaseClaim, TaskStoreError> {
            self.inner.claim_lease(task_id, owner, expected, ttl).await
        }
        async fn heartbeat(
            &self,
            task_id: &str,
            owner: &str,
            ttl: Duration,
        ) -> Result<(), TaskStoreError> {
            self.inner.heartbeat(task_id, owner, ttl).await
        }
        async fn release_lease(&self, task_id: &str, owner: &str) -> Result<bool, TaskStoreError> {
            self.inner.release_lease(task_id, owner).await
        }
        async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
            self.inner.expired_leases(limit).await
        }
        async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
            self.inner.park(task_id, request).await
        }
        async fn take_parked(
            &self,
            task_id: &str,
        ) -> Result<Option<ParkedRequest>, TaskStoreError> {
            self.inner.take_parked(task_id).await
        }
        async fn list(
            &self,
            filter: &synapse_task_store::TaskListFilter,
        ) -> Result<Vec<synapse_task_store::TaskListRow>, TaskStoreError> {
            self.inner.list(filter).await
        }
        async fn set_push_config(
            &self,
            task_id: &str,
            cfg: &PushConfig,
        ) -> Result<(), TaskStoreError> {
            self.inner.set_push_config(task_id, cfg).await
        }
        async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
            self.inner.push_configs(task_id).await
        }
        async fn delete_push_config(
            &self,
            task_id: &str,
            config_id: &str,
        ) -> Result<bool, TaskStoreError> {
            self.inner.delete_push_config(task_id, config_id).await
        }
        async fn add_usage(
            &self,
            task_id: &str,
            input: u64,
            output: u64,
            cost_usd: f64,
        ) -> Result<(), TaskStoreError> {
            self.inner.add_usage(task_id, input, output, cost_usd).await
        }
        async fn set_upstream_task_id(
            &self,
            task_id: &str,
            upstream_task_id: &str,
        ) -> Result<(), TaskStoreError> {
            self.inner
                .set_upstream_task_id(task_id, upstream_task_id)
                .await
        }
        fn supports_broker_mode(&self) -> bool {
            self.inner.supports_broker_mode()
        }
        fn backend_name(&self) -> &'static str {
            "flaky-read-events-test-double"
        }
    }

    /// Critical 2 (review round 1): a bounded number of transient read
    /// failures (fewer than [`TRANSIENT_READ_ATTEMPTS`]) must be fully
    /// absorbed by [`retry_transient`] — the caller never sees them, and
    /// the stored frame is still delivered.
    #[tokio::test]
    async fn tail_step_recovers_from_a_bounded_number_of_transient_read_failures() {
        let inner: Arc<dyn TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let flaky: Arc<dyn TaskStore> = Arc::new(FlakyReadEventsStore {
            inner: inner.clone(),
            failures_remaining: std::sync::atomic::AtomicU64::new(
                u64::from(TRANSIENT_READ_ATTEMPTS) - 1,
            ),
        });
        let broker = Arc::new(TaskBroker::new(
            flaky,
            TasksMode::Broker,
            TaskLimits::default(),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker.clone(), Arc::new(GatewayMetrics::default()));
        log.append_then_forward(&task_id, &Bytes::from_static(b"data: {\"n\":1}\n\n"))
            .await
            .unwrap();

        let mut state = TailState {
            last_seq: 0,
            caught_up: false,
            finished: false,
            checked_initial_truncation: true,
        };
        let frames = tail_step(&broker, &task_id, &mut state, Duration::from_millis(5))
            .await
            .expect("a bounded number of transient failures must be retried away");

        assert_eq!(frames.len(), 1);
        assert!(String::from_utf8_lossy(&frames[0]).contains(r#""n":1"#));
    }

    /// Critical 2 (review round 1): a transient fault that *exceeds* the
    /// retry budget must end the stream with an explicit error frame —
    /// never silently as though nothing were new (`unwrap_or_default`)
    /// or as though the task were simply gone (`.ok().flatten()`
    /// collapsing `Err` into `None`), both of which would serve a
    /// truncated prefix (or nothing at all) as a complete history.
    ///
    /// Mutation check: reverting `read_events(...).unwrap_or_default()`
    /// makes this test fail by returning `Some(vec![])` with `state.
    /// finished == true` and no error frame — see the Task 11 fix report.
    #[tokio::test]
    async fn tail_step_reports_an_explicit_error_after_persistent_store_failures_instead_of_closing_silently(
    ) {
        let inner: Arc<dyn TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let flaky: Arc<dyn TaskStore> = Arc::new(FlakyReadEventsStore {
            inner: inner.clone(),
            failures_remaining: std::sync::atomic::AtomicU64::new(u64::MAX),
        });
        let broker = Arc::new(TaskBroker::new(
            flaky,
            TasksMode::Broker,
            TaskLimits::default(),
        ));
        let task_id = new_task(&broker).await;

        let mut state = TailState {
            last_seq: 0,
            caught_up: false,
            finished: false,
            checked_initial_truncation: true,
        };
        let frames = tail_step(&broker, &task_id, &mut state, Duration::from_millis(5))
            .await
            .expect("a persistent fault still emits one explicit frame before ending");

        assert_eq!(frames.len(), 1, "{frames:?}");
        assert!(
            String::from_utf8_lossy(&frames[0]).contains("task event log unavailable"),
            "{:?}",
            String::from_utf8_lossy(&frames[0])
        );
        assert!(
            state.finished,
            "a persistent store fault must end the stream, not spin forever"
        );
    }

    /// Finding 6 (review round 1): a resubscribe whose `after_seq` is
    /// already at the truncation marker's own seq (the log's last
    /// frame-related entry) must still report the gap — the marker is
    /// unconditional, not contingent on whether the per-page scan happens
    /// to include it.
    ///
    /// Mutation check: skipping `truncated_at_or_before`'s initial check
    /// makes this test fail by delivering an empty history with no gap
    /// frame — see the Task 11 fix report.
    #[tokio::test]
    async fn replay_then_tail_reports_truncation_gap_even_when_after_seq_is_at_the_marker() {
        let store: Arc<dyn TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Broker,
            limits_with_cap(2),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker.clone(), Arc::new(GatewayMetrics::default()));
        for i in 0..4u32 {
            log.append_then_forward(&task_id, &Bytes::from(format!("data: {{\"n\":{i}}}\n\n")))
                .await
                .unwrap();
        }
        let marker_seq = broker.get(&task_id).await.unwrap().unwrap().last_seq;

        // Review round 2: no `.take(1)` — the whole stream must end on its
        // own (`state.finished`), and must end with *only* the gap frame,
        // never the survivors the client already has replayed to it
        // again. `.take(1)` could not have told a correct one-frame
        // answer apart from a truncated one-of-many answer; collecting
        // the whole thing can.
        let frames: Vec<Bytes> = tokio::time::timeout(
            Duration::from_secs(5),
            log.replay_then_tail(&task_id, marker_seq)
                .map(|r| r.unwrap())
                .collect(),
        )
        .await
        .expect("a truncated log must report the gap immediately, never hang tailing it");

        assert_eq!(
            frames.len(),
            1,
            "resuming at the marker must deliver the gap alone, no already-seen survivors: {frames:?}"
        );
        let text = String::from_utf8_lossy(&frames[0]);
        assert!(
            text.contains("truncat"),
            "a resubscribe resuming at or past the marker must still report the gap: {text}"
        );
        assert!(text.contains("-32011"), "{text}");
    }

    /// Round 2, Critical: the companion case to the one above — a marker
    /// that falls *inside* the replay window (`after_seq` strictly before
    /// the marker's own seq) must still deliver the surviving frames
    /// before the marker, in order, with the gap frame last.
    /// `truncated_at_or_before`'s upfront check must say `false` here and
    /// leave this case entirely to `translate_page`'s own per-page
    /// detection — the bug this test guards against is the upfront check
    /// firing unconditionally on *any* marker it finds, which would have
    /// swallowed these two survivors and answered with the gap frame
    /// alone.
    #[tokio::test]
    async fn replay_then_tail_delivers_survivors_before_the_gap_when_the_marker_is_inside_the_window(
    ) {
        let store: Arc<dyn TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Broker,
            limits_with_cap(2),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker.clone(), Arc::new(GatewayMetrics::default()));
        for i in 0..4u32 {
            log.append_then_forward(&task_id, &Bytes::from(format!("data: {{\"n\":{i}}}\n\n")))
                .await
                .unwrap();
        }

        let frames: Vec<Bytes> = tokio::time::timeout(
            Duration::from_secs(5),
            log.replay_then_tail(&task_id, 0)
                .map(|r| r.unwrap())
                .collect(),
        )
        .await
        .expect("must close once the gap is reported, never hang");

        assert_eq!(frames.len(), 3, "{frames:?}");
        assert!(
            String::from_utf8_lossy(&frames[0]).contains(r#""n":0"#),
            "{frames:?}"
        );
        assert!(
            String::from_utf8_lossy(&frames[1]).contains(r#""n":1"#),
            "{frames:?}"
        );
        let gap_text = String::from_utf8_lossy(&frames[2]);
        assert!(gap_text.contains("truncat"), "{gap_text}");
        assert!(gap_text.contains("-32011"), "{gap_text}");
    }

    /// Round 3, Item 1: the round-2 fix assumed the truncation marker is
    /// always the log's single most recent entry. It is not —
    /// `PushDispatcher::record_push_event` (Task 9) appends
    /// `push_delivery_exhausted`/`push_delivery_dropped` directly via
    /// `TaskStore::append_event`, bypassing `EventLog`'s cap path (and
    /// the marker) entirely, sharing this task's own seq sequence. This
    /// reproduces that exact log shape — `[…, marker, push_delivery_exhausted]`
    /// — and resubscribes right at the marker's own seq: the gap must
    /// still be reported even though the log's *current* last entry is
    /// the push-delivery event, not the marker.
    ///
    /// Mutation check: reverting to the round-2 "is the last entry the
    /// marker" check makes this test fail — see the Task 11 fix report
    /// for the pasted output.
    #[tokio::test]
    async fn replay_then_tail_reports_the_gap_even_when_a_push_delivery_event_lands_after_the_marker(
    ) {
        let store: Arc<dyn TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Broker,
            limits_with_cap(2),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker.clone(), Arc::new(GatewayMetrics::default()));
        for i in 0..4u32 {
            log.append_then_forward(&task_id, &Bytes::from(format!("data: {{\"n\":{i}}}\n\n")))
                .await
                .unwrap();
        }
        let marker_seq = broker.get(&task_id).await.unwrap().unwrap().last_seq;

        // Task 9's push-delivery bookkeeping, landing after the marker —
        // exactly the shape the review described, built the same way
        // `cap_boundary_skipped_by_an_intervening_event_still_gets_a_marker`
        // (events.rs's own earlier test) simulates it: a direct
        // `append_event` call, never through `EventLog`.
        broker
            .append_event(
                &task_id,
                &NewTaskEvent {
                    timestamp: Utc::now(),
                    event_type: "push_delivery_exhausted".to_string(),
                    details: json!({}),
                },
            )
            .await
            .unwrap();

        let frames: Vec<Bytes> = tokio::time::timeout(
            Duration::from_secs(5),
            log.replay_then_tail(&task_id, marker_seq)
                .map(|r| r.unwrap())
                .collect(),
        )
        .await
        .expect(
            "a truncated log must report the gap immediately, never hang tailing it \
             just because a push-delivery event landed after the marker",
        );

        assert_eq!(frames.len(), 1, "{frames:?}");
        let text = String::from_utf8_lossy(&frames[0]);
        assert!(text.contains("truncat"), "{text}");
        assert!(text.contains("-32011"), "{text}");
    }

    /// Round 3, Item 2: an exhausted re-read of the upstream id (the one
    /// `tail_step` performs when its early snapshot came back `None` and
    /// the page just read is non-empty) must never collapse into `None`
    /// — that would translate the page with no upstream id to rewrite,
    /// a no-op that hands the client the raw upstream id. Routed the
    /// same way every other exhausted read in `tail_step` is: the
    /// explicit `-32012` frame, stream ends.
    ///
    /// Mutation check: reverting the re-read to
    /// `.ok().flatten().and_then(...)` makes this test fail — see the
    /// Task 11 fix report for the pasted output.
    #[tokio::test]
    async fn tail_step_reports_an_explicit_error_when_the_upstream_id_re_read_is_exhausted_instead_of_leaking_the_raw_id(
    ) {
        let inner: Arc<dyn TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let failing: Arc<dyn TaskStore> = Arc::new(FailGetAfterNCallsStore {
            inner: inner.clone(),
            calls_allowed: std::sync::atomic::AtomicU64::new(1),
        });
        let broker = Arc::new(TaskBroker::new(
            failing,
            TasksMode::Broker,
            TaskLimits::default(),
        ));
        let task_id = new_task(&broker).await;
        // Seeded directly on `inner`, bypassing `broker` (and therefore
        // the `get`-call budget `FailGetAfterNCallsStore` enforces) —
        // `EventLog::append_then_forward` itself calls `broker.get` to
        // read the current `last_seq`, which would otherwise consume the
        // one allowed call before `tail_step` ever runs.
        inner
            .append_event(
                &task_id,
                &NewTaskEvent {
                    timestamp: Utc::now(),
                    event_type: FRAME_EVENT_TYPE.to_string(),
                    details: json!({
                        "frame_b64": B64.encode(
                            b"data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"id\":\"upstream-xyz\",\"status\":{\"state\":\"working\"}}}\n\n"
                        ),
                    }),
                },
            )
            .await
            .unwrap();

        let mut state = TailState {
            last_seq: 0,
            caught_up: false,
            finished: false,
            checked_initial_truncation: true,
        };
        let frames = tail_step(&broker, &task_id, &mut state, Duration::from_millis(5))
            .await
            .expect("an exhausted re-read still emits one explicit frame before ending");

        assert_eq!(frames.len(), 1, "{frames:?}");
        let text = String::from_utf8_lossy(&frames[0]);
        assert!(text.contains("task event log unavailable"), "{text}");
        assert!(
            !text.contains("upstream-xyz"),
            "an exhausted re-read must never leak the raw upstream id: {text}"
        );
        assert!(
            state.finished,
            "an exhausted re-read must end the stream, not spin forever"
        );
    }

    /// Wraps a real `TaskStore` whose `get` call fails unconditionally
    /// once more than `calls_allowed` calls have been made — for driving
    /// [`retry_transient`]'s retry budget to exhaustion deterministically
    /// on a *specific* `get` call (the upstream-id re-read) without
    /// affecting earlier ones (the record snapshot, task creation).
    struct FailGetAfterNCallsStore {
        inner: Arc<dyn TaskStore>,
        calls_allowed: std::sync::atomic::AtomicU64,
    }

    #[async_trait::async_trait]
    impl TaskStore for FailGetAfterNCallsStore {
        async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
            self.inner.create(record).await
        }
        async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
            let allowed = self
                .calls_allowed
                .fetch_update(
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                    |n| n.checked_sub(1),
                )
                .is_ok();
            if allowed {
                self.inner.get(task_id).await
            } else {
                Err(TaskStoreError::Backend("injected get failure".into()))
            }
        }
        async fn transition(
            &self,
            task_id: &str,
            to: TaskState,
            reason: Option<&str>,
        ) -> Result<TaskRecord, TaskStoreError> {
            self.inner.transition(task_id, to, reason).await
        }
        async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
            self.inner.mark_degraded(task_id).await
        }
        async fn append_event(
            &self,
            task_id: &str,
            event: &NewTaskEvent,
        ) -> Result<u64, TaskStoreError> {
            self.inner.append_event(task_id, event).await
        }
        async fn read_events(
            &self,
            task_id: &str,
            after_seq: u64,
            limit: usize,
        ) -> Result<Vec<TaskEvent>, TaskStoreError> {
            self.inner.read_events(task_id, after_seq, limit).await
        }
        async fn claim_lease(
            &self,
            task_id: &str,
            owner: &str,
            expected: Option<&str>,
            ttl: Duration,
        ) -> Result<LeaseClaim, TaskStoreError> {
            self.inner.claim_lease(task_id, owner, expected, ttl).await
        }
        async fn heartbeat(
            &self,
            task_id: &str,
            owner: &str,
            ttl: Duration,
        ) -> Result<(), TaskStoreError> {
            self.inner.heartbeat(task_id, owner, ttl).await
        }
        async fn release_lease(&self, task_id: &str, owner: &str) -> Result<bool, TaskStoreError> {
            self.inner.release_lease(task_id, owner).await
        }
        async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
            self.inner.expired_leases(limit).await
        }
        async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
            self.inner.park(task_id, request).await
        }
        async fn take_parked(
            &self,
            task_id: &str,
        ) -> Result<Option<ParkedRequest>, TaskStoreError> {
            self.inner.take_parked(task_id).await
        }
        async fn list(
            &self,
            filter: &synapse_task_store::TaskListFilter,
        ) -> Result<Vec<synapse_task_store::TaskListRow>, TaskStoreError> {
            self.inner.list(filter).await
        }
        async fn set_push_config(
            &self,
            task_id: &str,
            cfg: &PushConfig,
        ) -> Result<(), TaskStoreError> {
            self.inner.set_push_config(task_id, cfg).await
        }
        async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
            self.inner.push_configs(task_id).await
        }
        async fn delete_push_config(
            &self,
            task_id: &str,
            config_id: &str,
        ) -> Result<bool, TaskStoreError> {
            self.inner.delete_push_config(task_id, config_id).await
        }
        async fn add_usage(
            &self,
            task_id: &str,
            input: u64,
            output: u64,
            cost_usd: f64,
        ) -> Result<(), TaskStoreError> {
            self.inner.add_usage(task_id, input, output, cost_usd).await
        }
        async fn set_upstream_task_id(
            &self,
            task_id: &str,
            upstream_task_id: &str,
        ) -> Result<(), TaskStoreError> {
            self.inner
                .set_upstream_task_id(task_id, upstream_task_id)
                .await
        }
        fn supports_broker_mode(&self) -> bool {
            self.inner.supports_broker_mode()
        }
        fn backend_name(&self) -> &'static str {
            "fail-get-after-n-calls-test-double"
        }
    }

    /// Finding 5 (review round 1): `translate_frame` must rewrite only the
    /// `data:` payload, carrying every other SSE line through byte-for-byte
    /// — a client dispatching via `addEventListener('status-update')`
    /// rather than `onmessage` must still see the frame on replay.
    ///
    /// Mutation check: reconstructing the frame as a bare `data: {json}
    /// \n\n` block (discarding `event:`/`id:`/`retry:`) makes this test
    /// fail — see the Task 11 fix report for the pasted output.
    #[test]
    fn translate_frame_preserves_event_and_id_lines_and_only_rewrites_the_data_payload() {
        let raw = b"event: status-update\nid: 42\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"id\":\"upstream-123\",\"status\":{\"state\":\"working\"}}}\nretry: 3000\n\n";

        let out = translate_frame(raw, "synapse-abc", Some("upstream-123"));
        let text = String::from_utf8(out.to_vec()).unwrap();

        assert!(text.starts_with("event: status-update\n"), "{text}");
        assert!(text.contains("id: 42\n"), "{text}");
        assert!(text.contains("retry: 3000\n"), "{text}");
        assert!(text.contains(r#""id":"synapse-abc""#), "{text}");
        assert!(!text.contains("upstream-123"), "{text}");
    }
}
