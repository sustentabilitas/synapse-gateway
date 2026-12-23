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
        match self
            .last_event_is_truncation_marker(task_id, last_seq)
            .await
        {
            true => Ok(AppendOutcome::Truncated),
            false => self.append_truncation_marker(task_id).await,
        }
    }

    /// Whether the event at `last_seq` (the most recently appended one, by
    /// definition) is already a truncation marker — read via
    /// `TaskBroker::read_events` at `last_seq - 1` rather than, say,
    /// tracking a local flag, for the same reason `current_last_seq` itself
    /// re-reads the store: a local flag would go stale the moment another
    /// writer (Task 9's push-delivery events) appends anything else.
    /// `last_seq == 0` (nothing appended yet) is defensively treated as
    /// "no marker" without a store call, since `after_seq` has no valid
    /// predecessor to ask the store about.
    async fn last_event_is_truncation_marker(&self, task_id: &str, last_seq: u64) -> bool {
        let Some(after_seq) = last_seq.checked_sub(1) else {
            return false;
        };
        self.broker
            .read_events(task_id, after_seq, 1)
            .await
            .ok()
            .and_then(|events| events.into_iter().next())
            .is_some_and(|event| event.event_type == TRUNCATED_EVENT_TYPE)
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
/// `tail_poll_interval` before its next read rather than busy-poll), and
/// whether the stream is finished (a truncation marker was just emitted, or
/// the task is terminal and there is nothing further to wait for).
struct TailState {
    last_seq: u64,
    caught_up: bool,
    finished: bool,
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
    if state.caught_up {
        tokio::time::sleep(poll_interval).await;
    }

    let page = broker
        .read_events(task_id, state.last_seq, REPLAY_PAGE_SIZE)
        .await
        .unwrap_or_default();
    state.caught_up = page.len() < REPLAY_PAGE_SIZE;
    if let Some(last) = page.last() {
        state.last_seq = last.seq;
    }

    // Needed both for translation (every page) and, once caught up, for
    // the terminal check below — one extra store read per page, the same
    // trade-off `current_last_seq` already makes for the append path.
    let record = broker.get(task_id).await.ok().flatten();
    let upstream_id = record.as_ref().and_then(|r| r.upstream_task_id.clone());

    let frames = translate_page(&page, task_id, upstream_id.as_deref());
    let truncated = page.iter().any(|e| e.event_type == TRUNCATED_EVENT_TYPE);

    state.finished =
        truncated || (state.caught_up && record.map(|r| r.state.is_terminal()).unwrap_or(true));

    Some(frames)
}

/// Translates one page of raw [`TaskEvent`]s into forwardable SSE frames:
/// a [`FRAME_EVENT_TYPE`] event becomes its id-translated frame; the
/// [`TRUNCATED_EVENT_TYPE`] marker (at most one, always last — see the
/// module docs) becomes one synthesized gap frame, and nothing in the page
/// after it is considered; every other event type (Task 9's
/// `push_delivery_*` events among them) is dropped — the replay must
/// distinguish frames from the log's other entries, never forward them to
/// the client as though they were SSE data.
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
/// SSE frame (spec §5.6, gap 1 from the Task 11 brief: the live streaming
/// path never needed this because the client only ever saw frames in their
/// original upstream-id form — a *replay* is where it becomes acute, since
/// the client is resubscribing with the Synapse id it was given and must
/// never see a different one come back). Reconstructs the frame as a
/// single `data: {json}\n\n` block; a frame this module itself never wrote
/// (unparseable as a single JSON-RPC `data:` payload) passes through
/// byte-for-byte unchanged rather than inventing a translation.
fn translate_frame(raw: &[u8], synapse_id: &str, upstream_id: Option<&str>) -> Bytes {
    match parse_sse_envelope(raw) {
        None => Bytes::copy_from_slice(raw),
        Some(mut envelope) => {
            if let Some(result) = envelope.get_mut("result") {
                rewrite_outbound(result, synapse_id, upstream_id);
            }
            Bytes::from(format!("data: {envelope}\n\n"))
        }
    }
}

/// Extracts the full JSON-RPC envelope from one already-delimited SSE
/// frame's `data:` line(s) — the replay-path counterpart of
/// `a2a_proxy.rs`'s own `parse_sse_result`, duplicated rather than shared
/// across the two modules (this one needs the whole envelope to rewrite in
/// place; that one only ever needed `.get("result")`) since `events.rs`
/// sits below `a2a_proxy.rs` in this crate's dependency direction and must
/// not depend on it.
fn parse_sse_envelope(raw: &[u8]) -> Option<Value> {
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
}
