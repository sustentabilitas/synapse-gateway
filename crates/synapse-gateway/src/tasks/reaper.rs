//! Task 18: the reaper — recovers tasks whose owning replica died before
//! releasing its lease, and bounds the dispatcher's own steady-state cost by
//! being the thing that actually terminates a stale, unleaseable row.
//!
//! **Why this exists at all.** `tasks::lease`'s `LeaseGuard` releases on
//! `Drop`, but `Drop` can only *signal* — the detached heartbeat task that
//! performs the real `release_lease` call may never be polled again if the
//! process is killed rather than shut down gracefully (spec §5.7; see that
//! module's own docs). A claimant that dies between claiming and releasing
//! leaves `lease_owner` stamped until `lease_expires_at` passes. Nothing
//! else in this crate ever revisits such a row: the dispatcher's own sweep
//! (`tasks::dispatch::sweep_state`) only acts on a row with a dispatchable
//! `task_approved` event, and the live data-plane path only ever reads a
//! task a client is actively calling about. This module is the one thing
//! that reads `TaskStore::expired_leases` (via `TaskBroker::expired_leases`)
//! and recovers what it finds (spec §5.7, closing Task 16's carried gap).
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
//!   once rather than leaving it to drift back into the unleased-`Working`
//!   population the module docs above exist to bound.
//! - Otherwise (no streaming capability, no registered agent, or no upstream
//!   task id was ever learned): [`UpstreamEvent::LeaseExpired`] transitions
//!   the task to `Failed` with `failure_reason = "lease_expired"` directly,
//!   through the broker's one choke point — which fires the attached
//!   `PushNotifier` exactly as every other terminal transition does, with no
//!   separate push plumbing needed here.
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
//! **Scope note.** This closes the leased-and-expired half of the carried
//! cost problem. The *unleased* stale-`Working` population (a task that
//! entered `Working` and will never be continued, carrying no lease at all)
//! is a distinct condition `expired_leases` cannot see by construction — it
//! only ever returns rows with a lease, expired or not — and reclaiming it
//! is deliberately left out of this task's scope; see the task report for
//! why, and for who now owns it explicitly rather than by omission.

use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use synapse_a2a::A2aRegistry;
use synapse_task_store::{TaskRecord, TaskStoreError};
use uuid::Uuid;

use crate::telemetry::GatewayMetrics;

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
    pub fn spawn(
        broker: Arc<TaskBroker>,
        clients: ReaperClients,
        sweep_interval: Duration,
    ) -> ReaperHandle {
        let owner = format!("reap-{}", replica_id());
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(sweep_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                sweep_once(&broker, &clients, &owner).await;
            }
        });
        ReaperHandle { task }
    }
}

/// One sweep: lists up to [`REAP_PAGE_SIZE`] expired-lease candidates and
/// recovers each in turn. Candidates are handled sequentially, not
/// concurrently — a reaper racing its own sweep's own candidates serves no
/// purpose (each is a distinct task id), and sequential handling keeps one
/// slow upstream re-attach from fanning out into many simultaneous HTTP
/// calls this worker never promised to bound.
async fn sweep_once(broker: &Arc<TaskBroker>, clients: &ReaperClients, owner: &str) {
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
    for record in candidates {
        reap_one(broker, clients, owner, record).await;
    }
}

/// Recovers one candidate: claims its lease (expiry-aware takeover, never a
/// force-claim), re-reads the record under that claim, and either
/// re-attaches upstream (streaming-capable agents) or fails the task
/// directly with `lease_expired`. The claimed [`LeaseGuard`] is held as
/// `_guard` for the rest of this function and released by its own `Drop` on
/// every return path below.
async fn reap_one(
    broker: &Arc<TaskBroker>,
    clients: &ReaperClients,
    owner: &str,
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

    let agent = clients.registry.resolve(&current.agent_id);
    let streaming_agent = agent
        .as_ref()
        .filter(|a| declares_streaming(&a.card))
        .zip(current.upstream_task_id.as_deref());

    let reattached = match streaming_agent {
        Some((agent, upstream_task_id)) => {
            let event_log = Arc::new(EventLog::new(broker.clone(), clients.metrics.clone()));
            attempt_reattach(
                &clients.http,
                &agent.endpoint_url,
                upstream_task_id,
                broker,
                &event_log,
                &clients.metrics,
                &current.task_id,
                &current.agent_id,
            )
            .await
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

/// Makes one `tasks/resubscribe` call to `endpoint_url` for `upstream_task_id`
/// and, if it establishes an SSE stream, drains it: every frame is persisted
/// through `event_log` (translated to the Synapse task id first, exactly like
/// the live path's own `queue_forward` does) and, when it derives a state,
/// applied through `broker`. Returns `true` only if one of those applied
/// frames reaches a terminal state — the one outcome that counts as "resumed
/// brokering" rather than merely "connected".
///
/// Deliberately buffers the whole response (`resp.bytes()`) rather than
/// streaming it incrementally: this is a one-shot recovery attempt, not the
/// hot live path, and avoids growing a second incremental SSE state machine
/// alongside `a2a_proxy.rs`'s own `A2aSseStream` for what is meant to be rare,
/// bounded work. A pathologically large or never-ending resubscribe response
/// is an accepted risk of this V1 scope, exactly as `tasks::dispatch`'s own
/// "always unary" scope note accepts the equivalent risk for approved-action
/// dispatch.
#[allow(clippy::too_many_arguments)]
async fn attempt_reattach(
    http: &reqwest::Client,
    endpoint_url: &str,
    upstream_task_id: &str,
    broker: &TaskBroker,
    event_log: &EventLog,
    metrics: &GatewayMetrics,
    task_id: &str,
    agent_id: &str,
) -> bool {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": Uuid::new_v4().to_string(),
        "method": "tasks/resubscribe",
        "params": { "id": upstream_task_id },
    });

    let resp = match http
        .post(endpoint_url)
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
                task_id,
                error = %e,
                "reaper: re-attach request failed"
            );
            return false;
        }
    };

    if !resp.status().is_success() || !is_event_stream(&resp) {
        tracing::info!(
            target: "synapse::tasks",
            task_id,
            status = resp.status().as_u16(),
            "reaper: upstream did not resume the stream on re-attach"
        );
        return false;
    }

    let Ok(bytes) = resp.bytes().await else {
        return false;
    };

    for frame in split_sse_frames(&bytes) {
        let translated = translate_frame(&frame, task_id, Some(upstream_task_id));
        if event_log
            .append_then_forward(task_id, &translated)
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
        if let Some(updated) = apply_and_record(broker, metrics, task_id, agent_id, event).await {
            if updated.state.is_terminal() {
                return true;
            }
        }
    }
    false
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
fn split_sse_frames(raw: &bytes::Bytes) -> Vec<bytes::Bytes> {
    let mut frames = Vec::new();
    let mut consumed = 0usize;
    let mut search_from = 0usize;
    while let Some((frame_end, delim_len)) =
        crate::a2a_proxy::find_sse_frame_boundary(&raw[consumed..], search_from)
    {
        let raw_total = frame_end + delim_len;
        frames.push(raw.slice(consumed..consumed + raw_total));
        consumed += raw_total;
        search_from = 0;
    }
    let trailing = &raw[consumed..];
    let trimmed_len = trailing
        .iter()
        .rposition(|b| *b != b'\r' && *b != b'\n')
        .map(|idx| idx + 1)
        .unwrap_or(0);
    if trimmed_len > 0 {
        let mut last = Vec::with_capacity(trimmed_len + 2);
        last.extend_from_slice(&trailing[..trimmed_len]);
        last.extend_from_slice(b"\n\n");
        frames.push(bytes::Bytes::from(last));
    }
    frames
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
