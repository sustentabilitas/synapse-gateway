//! Task 15: tenant-scoped admin routes resolving a parked (`InputRequired`)
//! task — the operator-facing half of human-in-the-loop (spec §5.5). Task 14
//! built parking (`Action::Approve`/`requiresApproval` writes a
//! `ParkedRequest` and transitions to `InputRequired`); this module builds
//! resolution: `GET /internal/tasks` (the approval-queue "inbox" query),
//! `GET /internal/tasks/{id}` (one task's record plus a short event
//! summary), and `POST /internal/tasks/{id}/{cancel,approve,reject}`.
//!
//! **Scope boundary, deliberate:** this module never calls the upstream
//! agent. `approve` consumes the parked request (`TaskBroker::take_parked`,
//! single-shot by the store's own contract — see Review Focus 3 below),
//! optionally re-screens an edited `message` through the same guard policy,
//! and then *records the decision*: it appends the finalized resume
//! payload to the task's own event log. Actually re-dispatching that
//! payload upstream — with lease claiming, retry, and `SYNAPSE_TASKS_
//! APPROVAL_TTL_SECS` expiry — is Task 16's `DispatchWorker`, not this
//! module's job: this router's own constructor takes a `TaskBroker` and a
//! `Gateway`, with no A2A registry to resolve an upstream endpoint from,
//! which is itself why a live dispatch has no home here.
//!
//! **Ruling A (fix round 1): `approve` never transitions the task out of
//! `InputRequired`.** An earlier version moved it to `Working` on success,
//! reasoning that would at least stop the task from showing up in the
//! approval inbox. That was wrong: the only markers left behind were
//! `state = Working` plus a `task_approved` event, and nothing distinguishes
//! that from a task with a genuinely live, in-flight brokered call also
//! sitting at `Working` — Task 16's worker would have had to scan every
//! `Working` task's event log to tell "approved, awaiting dispatch" apart
//! from "do not touch, something is already talking to this agent", and a
//! mis-scan there re-dispatches a call that is already in flight. Task 16's
//! worker claims the task via the lease CAS (spec §5.7) and performs the
//! `InputRequired -> Working` transition itself, once it actually starts
//! dispatching — not on approval, which may happen long before any worker
//! picks the task up.
//!
//! **The Critical from fix round 1:** the `task_approved` event this module
//! appends is the *sole* durable record of what was approved — `take_
//! parked` already deleted the only other copy of the resume payload before
//! that append ever runs. Its append (and `reject`'s state-transition
//! `apply` call) are therefore not best-effort: on failure, the original
//! parked request is restored via `broker.park` (atomic with the
//! `InputRequired` transition the task in this flow never actually left,
//! so it is exactly reversible) and the call fails with `503`, writing no
//! ledger row for a decision that was never durably recorded.
//!
//! **Tenant scoping (the user's own binding ruling):** every single-task
//! route (`GET /internal/tasks/{id}`, `cancel`, `approve`, `reject`)
//! requires `gateway.tenant_of(ctx) == task.tenant`, and a mismatch returns
//! **404, identical to an unknown id** — never 403 — so a cross-tenant
//! probe cannot use the response to confirm the task exists at all.
//!
//! **Concurrency (Review Focus 3):** two simultaneous `approve` (or
//! `approve`/`reject`) calls on one parked task must resolve it exactly
//! once. The mechanism is `TaskStore::take_parked` itself, proven
//! single-shot by the conformance suite since Task 2
//! (`take_parked_is_single_shot`): both callers may see the task as
//! `InputRequired` in an initial read, but only one `take_parked` call
//! returns `Some` — the other gets `Ok(None)` and this module reports that
//! as `409`. No lock is built here; none is needed.
//!
//! **Authentication:** reachable at all, in a deployment with any approval
//! gate configured, only via `SYNAPSE_ADMIN_ADDR=shared` — enforced at boot
//! by `guard::validate::validate_approval_gate_requires_shared_admin`, not
//! by anything in this module. `AuthenticatedCtx` is read the same way
//! every other admin/API handler reads it
//! (`server::stamped_ctx_from_extensions`): verified when the admin router
//! is merged onto the authenticated API app (`shared_admin`), falling back
//! to legacy `x-synapse-*` headers on a dedicated, unauthenticated admin
//! listener — the same pre-existing tradeoff every other admin route
//! (`/internal/reload`, `/internal/a2a/agents`, ...) already has, not one
//! this module introduces.

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};

use synapse_task_store::{
    NewTaskEvent, ParkedRequest, TaskListFilter, TaskListRow, TaskRecord, TaskState,
    TaskStoreError, DEFAULT_TASK_LIST_LIMIT, MAX_TASK_LIST_LIMIT,
};

use crate::gateway::{Gateway, RequestCtx};
use crate::guard::leaves::a2a_request_leaves;
use crate::guard::GuardLane;
use crate::ledger::UsageEntry;
use crate::server::stamped_ctx_from_extensions;

use super::machine::{TaskBroker, UpstreamEvent};
use super::state_to_str;

#[derive(Clone)]
struct AdminState {
    broker: Arc<TaskBroker>,
    gateway: Arc<Gateway>,
}

/// Mounts the five Task 15 admin routes. Call site: `server.rs`'s
/// `apps_with_reload`, merged onto the admin router beside
/// `reload_admin_router`, only when `gateway.task_broker` is `Some` — under
/// `TasksMode::Disabled` (no store, no broker) these routes do not exist at
/// all, the same zero-change guarantee every other task-aware surface in
/// this crate keeps.
pub fn tasks_admin_router(broker: Arc<TaskBroker>, gateway: Arc<Gateway>) -> Router {
    Router::new()
        .route("/internal/tasks", get(list_tasks))
        .route("/internal/tasks/{id}", get(get_task))
        .route("/internal/tasks/{id}/cancel", post(cancel_task))
        .route("/internal/tasks/{id}/approve", post(approve_task))
        .route("/internal/tasks/{id}/reject", post(reject_task))
        .with_state(AdminState { broker, gateway })
}

#[derive(Debug, Deserialize, Default)]
struct ListQuery {
    tenant: Option<String>,
    agent: Option<String>,
    state: Option<String>,
    since: Option<String>,
    after: Option<String>,
    limit: Option<usize>,
}

#[derive(Debug, Deserialize, Default)]
struct ApproveBody {
    #[serde(default)]
    note: Option<String>,
    /// Replaces the parked request's A2A `message` before resumption. When
    /// present, the edited payload is re-screened through `GuardEngine::
    /// screen` with the same policy the parked request itself was
    /// originally screened under — see `rescreen_edit`'s own docs for why
    /// this is skipped entirely when no edit is given.
    #[serde(default)]
    message: Option<Value>,
}

#[derive(Debug, Deserialize, Default)]
struct RejectBody {
    #[serde(default)]
    note: Option<String>,
}

fn parse_task_state(s: &str) -> Option<TaskState> {
    match s {
        "submitted" => Some(TaskState::Submitted),
        "working" => Some(TaskState::Working),
        "input-required" => Some(TaskState::InputRequired),
        "auth-required" => Some(TaskState::AuthRequired),
        "completed" => Some(TaskState::Completed),
        "canceled" => Some(TaskState::Canceled),
        "failed" => Some(TaskState::Failed),
        "rejected" => Some(TaskState::Rejected),
        _ => None,
    }
}

fn bad_request(kind: &str, detail: impl Into<String>) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": { "type": kind, "detail": detail.into() } })),
    )
        .into_response()
}

/// The single 404 body for both "no such task" and "task belongs to a
/// different tenant" — byte-identical on purpose, so a cross-tenant probe
/// gets nothing a genuinely unknown id wouldn't also produce.
fn not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": { "type": "not_found" } })),
    )
        .into_response()
}

fn conflict(kind: &str, detail: impl Into<String>) -> Response {
    (
        StatusCode::CONFLICT,
        Json(json!({ "error": { "type": kind, "detail": detail.into() } })),
    )
        .into_response()
}

fn internal_error(detail: impl Into<String>) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": { "type": "internal_error", "detail": detail.into() } })),
    )
        .into_response()
}

/// A decision could not be durably recorded (the Critical from fix round
/// 1): the task has already been re-parked back to exactly where it was,
/// so this is a "try again" signal, not "something is broken forever" —
/// `503`, not `500`.
fn service_unavailable(detail: impl Into<String>) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({ "error": { "type": "internal_error", "detail": detail.into() } })),
    )
        .into_response()
}

fn task_json(record: &TaskRecord) -> Value {
    json!({
        "id": record.task_id,
        "agentId": record.agent_id,
        "tenant": record.tenant,
        "workspace": record.workspace,
        "state": state_to_str(record.state),
        "createdAt": record.created_at.to_rfc3339(),
        "updatedAt": record.updated_at.to_rfc3339(),
        "degraded": record.degraded,
        "failureReason": record.failure_reason,
    })
}

/// The approval/question artifact a parked request carries, in the same
/// `{artifactId, name, parts: [{kind: "data", data: {...}}]}` shape
/// `a2a_proxy.rs`'s `handle_approval_park` already returns to a client on
/// the live path — so an inbox UI renders one artifact shape regardless of
/// whether it came from the live response or this listing.
fn approval_artifact(parked: &ParkedRequest) -> Value {
    let policy = parked.data.get("policy").cloned().unwrap_or(Value::Null);
    let reason = parked.data.get("reason").cloned().unwrap_or(Value::Null);
    let scanners = parked.data.get("scanners").cloned().unwrap_or(json!([]));
    json!({
        "artifactId": "approval-required",
        "name": "approval-required",
        "parts": [{
            "kind": "data",
            "data": { "policy": policy, "reason": reason, "scanners": scanners },
        }],
    })
}

fn list_row_json(row: &TaskListRow) -> Value {
    let mut v = task_json(&row.record);
    v["artifact"] = row
        .parked
        .as_ref()
        .map(approval_artifact)
        .unwrap_or(Value::Null);
    v
}

/// `GET /internal/tasks` — the approval-queue inbox query: filterable by
/// state and agent, sorted oldest-pending-first, and carrying each row's
/// approval/question artifact inline (no N+1 fetch — `TaskStore::list`'s
/// own join). Paginated on the UUIDv7 task id (`after`/`next`), which is
/// already time-ordered, rather than an offset.
///
/// Tenant scoping: **always** pinned to `Gateway::tenant_of(ctx)` — the
/// same resolution (`ctx.tenant`, falling back to the configured default
/// tenant) every single-task route in this module uses. A caller can never
/// widen the listing past its own resolved tenant by passing a different
/// `?tenant=` value: that query parameter is accepted (documented in the
/// route table) but is intersected with, never substituted for, the
/// caller's own tenant — an unauthenticated caller on a dedicated admin
/// listener (one with no approval gate configured — see the boot check
/// that forbids that combination otherwise) must not be able to request
/// another tenant's queue just by naming it.
async fn list_tasks(
    State(state): State<AdminState>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
    Query(q): Query<ListQuery>,
) -> Response {
    let (ctx, _request_id) =
        stamped_ctx_from_extensions(&extensions, &headers, &state.gateway.default_tenant);
    let own_tenant = state.gateway.tenant_of(&ctx).to_string();
    if q.tenant.as_deref().is_some_and(|t| t != own_tenant) {
        return bad_request(
            "tenant_mismatch",
            "the `tenant` filter must match the caller's own tenant",
        );
    }
    let tenant = Some(own_tenant);

    let state_filter = match q.state.as_deref().map(parse_task_state) {
        Some(None) => return bad_request("invalid_state", "unknown task state"),
        Some(Some(s)) => Some(s),
        None => None,
    };
    let since_filter = match q.since.as_deref().map(parse_rfc3339) {
        Some(Err(e)) => return bad_request("invalid_since", e),
        Some(Ok(ts)) => Some(ts),
        None => None,
    };

    let filter = TaskListFilter {
        task_id: None,
        tenant,
        agent_id: q.agent.clone(),
        state: state_filter,
        since: since_filter,
        after_task_id: q.after.clone(),
        limit: q
            .limit
            .unwrap_or(DEFAULT_TASK_LIST_LIMIT)
            .clamp(1, MAX_TASK_LIST_LIMIT),
    };

    match state.broker.list(&filter).await {
        Ok(rows) => {
            let next = rows.last().map(|r| r.record.task_id.clone());
            Json(json!({
                "tasks": rows.iter().map(list_row_json).collect::<Vec<_>>(),
                "next": next,
            }))
            .into_response()
        }
        Err(e) => internal_error(e.to_string()),
    }
}

/// `GET /internal/tasks/{id}` — one task's record plus a short summary of
/// its own event log (`seq`, `eventType`, `timestamp` only — never the raw
/// `details`, which can carry a parked request's full body; the inline
/// artifact field below is the one place this response exposes that).
async fn get_task(
    State(state): State<AdminState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    let (ctx, _request_id) =
        stamped_ctx_from_extensions(&extensions, &headers, &state.gateway.default_tenant);
    let tenant = state.gateway.tenant_of(&ctx).to_string();

    let filter = TaskListFilter {
        task_id: Some(id.clone()),
        limit: 1,
        ..Default::default()
    };
    let row = match state.broker.list(&filter).await {
        Ok(rows) => rows.into_iter().next(),
        Err(e) => return internal_error(e.to_string()),
    };
    let row = match row {
        Some(r) if r.record.tenant == tenant => r,
        _ => return not_found(),
    };

    let events = state
        .broker
        .read_events(&id, 0, 200)
        .await
        .unwrap_or_default();
    let mut body = list_row_json(&row);
    body["events"] = json!(events
        .iter()
        .map(|e| json!({
            "seq": e.seq,
            "eventType": e.event_type,
            "timestamp": e.timestamp.to_rfc3339(),
        }))
        .collect::<Vec<_>>());
    Json(json!({ "task": body })).into_response()
}

/// Resolves `id` tenant-scoped, returning the matching `404` for both "no
/// such task" and "task belongs to a different tenant" — see this module's
/// own docs on why those two cases must be indistinguishable.
#[allow(clippy::result_large_err)]
async fn tenant_scoped_record(
    state: &AdminState,
    ctx: &RequestCtx,
    id: &str,
) -> Result<TaskRecord, Response> {
    let tenant = state.gateway.tenant_of(ctx).to_string();
    match state.broker.get(id).await {
        Ok(Some(record)) if record.tenant == tenant => Ok(record),
        Ok(_) => Err(not_found()),
        Err(_) => Err(not_found()),
    }
}

/// `POST /internal/tasks/{id}/cancel` — a minimal, tenant-scoped cancel for
/// a task that is not (or no longer) parked. Unspecified by Task 15's own
/// test list; kept intentionally small: it does not attempt to notify the
/// upstream agent (that needs a live connection this router has no access
/// to — the same reason `approve` records a decision instead of
/// dispatching one, see the module docs above) and simply records the
/// broker-owned `Canceled` transition, refusing on an already-terminal
/// task the same way every other transition in this crate does.
async fn cancel_task(
    State(state): State<AdminState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    let (ctx, _request_id) =
        stamped_ctx_from_extensions(&extensions, &headers, &state.gateway.default_tenant);
    let record = match tenant_scoped_record(&state, &ctx, &id).await {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    if record.state.is_terminal() {
        return conflict("already_terminal", state_to_str(record.state));
    }
    match state
        .broker
        .apply(&id, UpstreamEvent::Frame(TaskState::Canceled))
        .await
    {
        Ok(outcome) => {
            // Important (final fix wave completion): the choke-point event
            // and warn inside `apply` fire unconditionally, but the metric
            // is a per-call flag each caller must read (`a2a_proxy.rs`,
            // `dispatch.rs`, `reaper.rs` already do) — an operator-approved,
            // still-undispatched task cancelled here is a genuine
            // abandonment and must be counted too, or an operator alerting
            // on `synapse_a2a_task_approval_abandoned_total` misses it.
            if outcome.approval_abandoned {
                state.gateway.metrics.task_approval_abandoned();
            }
            let updated = outcome.record;
            state
                .gateway
                .metrics
                .task_transition(&updated.agent_id, "canceled");
            state.gateway.metrics.task_active_dec(&updated.agent_id);
            Json(json!({ "task": task_json(&updated) })).into_response()
        }
        Err(TaskStoreError::TerminalState { current }) => {
            conflict("already_terminal", state_to_str(current))
        }
        Err(e) => internal_error(e.to_string()),
    }
}

/// Re-screens an edited approve `message` through `GuardEngine::screen`
/// under the same policy the parked request was originally screened
/// under (Review Focus 2). Returns `Some(reason)` when the edit must be
/// refused:
///
/// - the screen itself blocked (`Err`), or
/// - the edited content **still** matches an `action = "approve"` scanner
///   (`GuardDecision::approve_scanners` non-empty) — an edit that trips
///   the very same gate it is trying to get past cannot be allowed to
///   resolve itself; there is no second human in this synchronous call to
///   approve *that*.
///
/// Deliberately never called for an unedited approval: re-screening the
/// *original* parked content would always find the same approve-scanner
/// match that parked it in the first place (nothing changed), which would
/// make a plain, no-edit approval impossible. Only a `message` override
/// changes the content enough for re-screening to mean anything.
async fn rescreen_edit(
    gateway: &Gateway,
    policy: &str,
    method: &str,
    params: &mut Value,
) -> Option<String> {
    let segments = a2a_request_leaves(method, params);
    if segments.is_empty() {
        return None;
    }
    let snap = gateway.snapshot();
    let screened = snap.guard.screen(policy, GuardLane::A2a, segments).await;
    match screened.outcome {
        Err(e) => Some(e.to_string()),
        Ok(d) if !d.approve_scanners.is_empty() => Some(format!(
            "edited message still matches approval-gated scanner(s): {}",
            d.approve_scanners.join(", ")
        )),
        Ok(_) => None,
    }
}

fn approver_identity(ctx: &RequestCtx) -> (Option<String>, Option<String>) {
    (ctx.user.clone(), ctx.agent_id.clone())
}

/// A stable digest of `value` — Ruling B (fix round 1): the
/// `task_approval` ledger row records this instead of the edited payload
/// itself. A cost-ledger row is the wrong home for an unbounded A2A message
/// body, and it may contain exactly the content a guardrail flagged — the
/// same reasoning behind the scanner restriction that keeps a flagged
/// credential out of the task store in the first place
/// (`ACTION_RISK_SCANNERS`, `guard/validate.rs`). An auditor gets "this
/// operator pushed this exact content through the gate" (this digest) plus
/// a pointer to the content itself (the task-event seq recorded alongside
/// it — see `record_approval_ledger`), without the ledger ever copying
/// sensitive material.
///
/// SHA-256, hex-encoded (fix round 3; a 64-bit `DefaultHasher` was used
/// through fix round 2). Two reasons that one had to go, surfaced once the
/// digest started shipping outside this process (round 2 put it on
/// `UsageEvent`, published to Pub/Sub and SNS): `DefaultHasher`'s algorithm
/// is explicitly **not** guaranteed stable across Rust toolchain versions
/// — a digest recorded today could silently stop reproducing after a
/// compiler bump, defeating the one claim this value exists to support
/// ("this operator pushed this exact content, at this time"), which is
/// inherently a claim about the past and must keep matching the same input
/// forever, not just within one build; and 64 bits is thin for an audit
/// identifier whose entire job is "matches or doesn't", with no tolerance
/// for an accidental collision. `sha2` was already resolved in this
/// workspace's `Cargo.lock` (pulled in transitively by `sqlx-core`/
/// `sqlx-macros` at `0.10.9`) before this change added it as this crate's
/// own direct dependency at the same `0.10` line, so this costs nothing
/// new to compile.
fn stable_digest(value: &Value) -> String {
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    let digest = Sha256::digest(&bytes);
    format!("{digest:x}")
}

/// Restores `parked` exactly as `take_parked` found it. `broker.park` is
/// atomic with the `InputRequired` transition — a no-op here, since
/// (Ruling A) the task never actually left `InputRequired` in this flow —
/// so this is exactly reversible unless the task has independently raced
/// to a terminal state in the meantime (e.g. a concurrent `cancel`).
/// Best-effort and silent to the caller: whoever calls this has already
/// decided to fail the request for its own reason (a durable write that
/// could not be recorded, or a refused edit); this only tries to leave the
/// task retryable, not a second place for that decision to be made. A
/// failure here is logged, since it means the task may now need manual
/// intervention (stuck `InputRequired` with no parked row).
///
/// `pub(crate)`, taking the broker directly rather than this module's own
/// `AdminState`: fix round 1, Important 3 makes `tasks/dispatch.rs`'s
/// `maybe_expire` the third sibling of this exact pattern (`approve`'s
/// durable-append failure, `reject`'s state-write failure, and now the
/// approval-TTL sweep's own expiry `apply` failure) — one re-park
/// implementation shared across all three, not a duplicated copy per
/// module.
pub(crate) async fn re_park(broker: &TaskBroker, id: &str, parked: &ParkedRequest) {
    if let Err(e) = broker.park(id, parked).await {
        tracing::warn!(
            target: "synapse::tasks",
            task_id = %id,
            error = %e,
            "failed to re-park a task after its decision could not be durably recorded; \
             it may now require manual intervention"
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn record_approval_ledger(
    gateway: &Gateway,
    ctx: &RequestCtx,
    tenant: &str,
    task_id: &str,
    target_agent_id: &str,
    decision: &str,
    request_id: &str,
    digest: Option<String>,
    event_seq: Option<u64>,
) {
    let (user, approver_agent_id) = approver_identity(ctx);
    gateway.ledger.enqueue(UsageEntry {
        ts: Utc::now(),
        tenant: tenant.to_string(),
        workspace: ctx.workspace.clone(),
        user,
        agent_id: approver_agent_id,
        thread: ctx.thread.clone(),
        message: ctx.message.clone(),
        route: "internal/tasks".to_string(),
        provider: "internal".to_string(),
        model: target_agent_id.to_string(),
        lane: "admin".to_string(),
        input_tokens: 0,
        output_tokens: 0,
        cost_usd: 0.0,
        request_id: request_id.to_string(),
        status: decision.to_string(),
        op: "task_approval".to_string(),
        user_task_type: ctx.user_task_type.clone(),
        ai_task_type: ctx
            .ai_task_type
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "simple".to_string()),
        // Ruling B, fix round 2: `UsageEntry` gained its own
        // `approval_digest`/`approval_event_seq` fields for this —
        // `tier`/`score` are documented as "`op = route_decision` only"
        // and stay exactly that on every row this function writes.
        // `approval_digest` carries `stable_digest`'s hex digest of the
        // edited payload (`None` when the approval carried no edit at all
        // — there is nothing to digest), and `approval_event_seq` carries
        // the task-event seq (`append_event`'s own return value) the
        // digest corresponds to, so an auditor can find the full content
        // in the task's own event log without it ever living in the
        // ledger.
        score: None,
        confidence: None,
        tier: None,
        outcome: Some(decision.to_string()),
        task_id: Some(task_id.to_string()),
        approval_digest: digest,
        approval_event_seq: event_seq,
    });
}

/// `POST /internal/tasks/{id}/approve` — consumes the parked request
/// (single-shot arbiter for concurrent callers, Review Focus 3), optionally
/// re-screens an edited `message`, and records the decision by appending
/// the finalized resume payload to the task's event log. Never dispatches
/// upstream and never itself moves the task out of `InputRequired` — see
/// the module docs ("Ruling A") for why.
///
/// Three distinct failure shapes, each preserving the parked request so the
/// operator can retry rather than losing it:
///
/// - the edit cannot even be applied (`params` is not a JSON object —
///   legal positional JSON-RPC params, and the parked body is
///   attacker-controlled) — `400`, original request re-parked unedited;
/// - the edit is applied but re-screening refuses it — `400`, original
///   request re-parked unedited (fix round 1: previously this terminally
///   `Rejected` the task with no way back from a single operator typo);
/// - the durable append itself fails — `503`, the exact request (edited or
///   not) re-parked, no ledger row written (the Critical from fix round
///   1).
async fn approve_task(
    State(state): State<AdminState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
    Json(body): Json<ApproveBody>,
) -> Response {
    let (ctx, request_id) =
        stamped_ctx_from_extensions(&extensions, &headers, &state.gateway.default_tenant);
    let tenant = state.gateway.tenant_of(&ctx).to_string();

    let record = match tenant_scoped_record(&state, &ctx, &id).await {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    if record.state != TaskState::InputRequired {
        return conflict("not_parked", state_to_str(record.state));
    }

    let parked = match state.broker.take_parked(&id).await {
        Ok(Some(p)) => p,
        Ok(None) => return conflict("already_resolved", "task is no longer awaiting a decision"),
        Err(e) => return internal_error(e.to_string()),
    };

    let mut data = parked.data.clone();
    let mut digest = None;
    if let Some(edit) = body.message.clone() {
        // `get_mut`/`as_object_mut`, never `IndexMut` (`data[...][...] =`)
        // on a value whose shape the caller controls: `requiresApproval`
        // parks every non-control method, including `custom/*` ones, and
        // JSON-RPC 2.0 params may legally be a positional array —
        // `IndexMut` on a `Value::Array` panics (confirmed: it panics with
        // "cannot access key ... in JSON array"), which would turn one
        // operator edit on an array-params task into a panicking admin
        // handler. Refuse with `400` instead.
        let params_obj = match data
            .get_mut("body")
            .and_then(|b| b.get_mut("params"))
            .and_then(Value::as_object_mut)
        {
            Some(obj) => obj,
            None => {
                // Fix round 3 (Important): this refusal is a sibling of
                // the edit-blocked path just below and must leave the same
                // kind of audit trace — a digest of whatever the operator
                // submitted plus a task-event reference — rather than
                // silently re-parking with no ledger row at all.
                const REASON: &str = "the parked request's params is not a JSON object; \
                     a message override cannot be applied to positional params";
                // Scoped to `edit` itself — the raw `message` value the
                // operator submitted, stored verbatim at this event's own
                // `details.submitted_message` below, since there is no
                // merged `data` to digest instead (the edit was refused
                // before it could be applied to the parked request at
                // all).
                let digest = Some(stable_digest(&edit));
                let seq = state
                    .broker
                    .append_event(
                        &id,
                        &NewTaskEvent {
                            timestamp: Utc::now(),
                            event_type: "task_approval_edit_blocked".to_string(),
                            details: json!({
                                "note": body.note,
                                "reason": REASON,
                                "submitted_message": edit,
                            }),
                        },
                    )
                    .await
                    .ok();
                re_park(&state.broker, &id, &parked).await;
                record_approval_ledger(
                    &state.gateway,
                    &ctx,
                    &tenant,
                    &id,
                    &record.agent_id,
                    "invalid_edit_target",
                    &request_id,
                    digest,
                    seq,
                );
                return bad_request("invalid_edit_target", REASON);
            }
        };
        params_obj.insert("message".to_string(), edit.clone());
        // Fix round 3: scoped to `edit` (the A2A `message` object the
        // operator actually supplied in this request's own JSON body, at
        // `message` top-level) — not `data`, the full resume/edited
        // payload. Minor (whole-branch review): which key that payload
        // lands under depends on which event this edit ends up producing,
        // and an auditor following `approval_event_seq` must use the right
        // one for the event they actually landed on:
        // - if re-screening refuses this edit, the `task_approval_edit_
        //   blocked` event below stores it at `details.edited`, so the
        //   path to reproduce this digest is `edited.body.params.message`;
        // - if it is accepted, `data` becomes the `task_approved` event's
        //   `details.resume` (admin.rs's `approve_task`, below) instead, so
        //   the equivalent path there is `resume.body.params.message`.
        // Either way it is the exact path this same `insert` just wrote
        // `edit` into — deliberately that path, not `data` wholesale: the
        // message is what the operator supplied, the rest of `data` is the
        // gateway's own unedited bookkeeping
        // (identity headers, policy name, timestamps) around it.
        digest = Some(stable_digest(&edit));

        let method = data["body"]["method"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let policy = data["policy"].as_str().unwrap_or("default").to_string();
        let mut params = data["body"]["params"].clone();
        if let Some(reason) = rescreen_edit(&state.gateway, &policy, &method, &mut params).await {
            // Fix round 1 (Important): re-park the *original*, unedited
            // request rather than terminally rejecting the task — the
            // payload is already consumed by `take_parked`, so destroying
            // it here on a refused edit would leave no way back from a
            // single operator typo, while returning `400` (which invites a
            // retry) on a task that is now terminal would be actively
            // misleading.
            let seq = state
                .broker
                .append_event(
                    &id,
                    &NewTaskEvent {
                        timestamp: Utc::now(),
                        event_type: "task_approval_edit_blocked".to_string(),
                        details: json!({ "note": body.note, "reason": reason, "edited": data }),
                    },
                )
                .await
                .ok();
            re_park(&state.broker, &id, &parked).await;
            record_approval_ledger(
                &state.gateway,
                &ctx,
                &tenant,
                &id,
                &record.agent_id,
                "edit_blocked",
                &request_id,
                digest,
                seq,
            );
            let current = state
                .broker
                .get(&id)
                .await
                .ok()
                .flatten()
                .unwrap_or_else(|| record.clone());
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": { "type": "approval_edit_blocked", "detail": reason },
                    "task": task_json(&current),
                })),
            )
                .into_response();
        }
        data["body"]["params"] = params;
    }

    match state
        .broker
        .append_event(
            &id,
            &NewTaskEvent {
                timestamp: Utc::now(),
                event_type: "task_approved".to_string(),
                details: json!({ "resume": data, "note": body.note }),
            },
        )
        .await
    {
        Ok(seq) => {
            record_approval_ledger(
                &state.gateway,
                &ctx,
                &tenant,
                &id,
                &record.agent_id,
                "approved",
                &request_id,
                digest,
                Some(seq),
            );
            Json(json!({ "task": task_json(&record), "decision": "approved" })).into_response()
        }
        Err(e) => {
            // The Critical from fix round 1: this event is the sole
            // durable record of what was approved (`take_parked` already
            // deleted the only other copy), so its failure must not be
            // swallowed into a `warn!` behind a `200`. Restore the
            // original parked request and fail loudly.
            re_park(&state.broker, &id, &parked).await;
            service_unavailable(format!(
                "failed to durably record the approval decision: {e}"
            ))
        }
    }
}

/// `POST /internal/tasks/{id}/reject` — consumes the parked request (same
/// single-shot arbiter `approve` uses, so an approve/reject race resolves
/// exactly once too) and transitions the task to `Rejected`. If that state
/// write itself fails, the task is re-parked rather than left permanently
/// unresolvable (fix round 1, "fix the sibling the same way" as `approve`'s
/// Critical): before this fix, a failed `apply` here left the task
/// `InputRequired` with no parked row, so every later `approve`/`reject`
/// call would see `take_parked` return `Ok(None)` and `409` forever.
async fn reject_task(
    State(state): State<AdminState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
    Json(body): Json<RejectBody>,
) -> Response {
    let (ctx, request_id) =
        stamped_ctx_from_extensions(&extensions, &headers, &state.gateway.default_tenant);
    let tenant = state.gateway.tenant_of(&ctx).to_string();

    let record = match tenant_scoped_record(&state, &ctx, &id).await {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    if record.state != TaskState::InputRequired {
        return conflict("not_parked", state_to_str(record.state));
    }

    let parked = match state.broker.take_parked(&id).await {
        Ok(Some(p)) => p,
        Ok(None) => return conflict("already_resolved", "task is no longer awaiting a decision"),
        Err(e) => return internal_error(e.to_string()),
    };

    let updated = match state
        .broker
        .apply(&id, UpstreamEvent::Frame(TaskState::Rejected))
        .await
    {
        Ok(outcome) => outcome.record,
        Err(e) => {
            re_park(&state.broker, &id, &parked).await;
            return service_unavailable(format!(
                "failed to durably record the rejection decision: {e}"
            ));
        }
    };
    state
        .gateway
        .metrics
        .task_transition(&updated.agent_id, "rejected");
    state.gateway.metrics.task_active_dec(&updated.agent_id);

    // Best-effort, unlike the `apply` above: `Rejected` is terminal and
    // already durably written by the successful `apply`, so losing this
    // diagnostic event loses an audit nicety, never the decision itself —
    // re-parking on its failure would wrongly resurrect an
    // already-correctly-rejected task.
    if let Err(e) = state
        .broker
        .append_event(
            &id,
            &NewTaskEvent {
                timestamp: Utc::now(),
                event_type: "task_rejected".to_string(),
                details: json!({ "note": body.note }),
            },
        )
        .await
    {
        tracing::warn!(
            target: "synapse::tasks",
            task_id = %id,
            error = %e,
            "failed to record rejection event"
        );
    }

    record_approval_ledger(
        &state.gateway,
        &ctx,
        &tenant,
        &id,
        &record.agent_id,
        "rejected",
        &request_id,
        None,
        None,
    );

    Json(json!({ "task": task_json(&updated), "decision": "rejected" })).into_response()
}

fn parse_rfc3339(s: &str) -> Result<chrono::DateTime<Utc>, String> {
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| format!("invalid `since` timestamp {s:?}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fix round 3: asserts a literal, known SHA-256 hex digest for a
    /// known input — stronger evidence than a round-trip (encode then
    /// decode the same way), since it pins the exact algorithm and byte
    /// shape rather than only checking internal consistency.
    /// `printf '%s' '{"text":"hello"}' | shasum -a 256` independently
    /// confirms the expected value below.
    #[test]
    fn stable_digest_matches_a_known_sha256_hex_value() {
        let value = json!({ "text": "hello" });
        assert_eq!(
            stable_digest(&value),
            "cbbbdcd27692344de5dbab3abcaba413fb0f45307267de7081401576df1cb176"
        );
    }
}
