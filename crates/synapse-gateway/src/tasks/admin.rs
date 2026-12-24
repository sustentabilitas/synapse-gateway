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
//! payload to the task's own event log and moves the task to `Working` so
//! it stops appearing in the approval inbox. Actually re-dispatching that
//! payload upstream — with lease claiming, retry, and `SYNAPSE_TASKS_
//! APPROVAL_TTL_SECS` expiry — is Task 16's `DispatchWorker`, not this
//! module's job: this router's own constructor takes a `TaskBroker` and a
//! `Gateway`, with no A2A registry to resolve an upstream endpoint from,
//! which is itself why a live dispatch has no home here.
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
        Ok(updated) => {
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

#[allow(clippy::too_many_arguments)]
fn record_approval_ledger(
    gateway: &Gateway,
    ctx: &RequestCtx,
    tenant: &str,
    task_id: &str,
    target_agent_id: &str,
    decision: &'static str,
    request_id: &str,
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
        score: None,
        confidence: None,
        tier: None,
        outcome: Some(decision.to_string()),
        task_id: Some(task_id.to_string()),
    });
}

/// `POST /internal/tasks/{id}/approve` — consumes the parked request
/// (single-shot arbiter for concurrent callers, Review Focus 3), optionally
/// re-screens an edited `message`, and records the decision: appends the
/// finalized resume payload to the task's event log and moves the task to
/// `Working` (out of the approval inbox). Never dispatches upstream — see
/// the module docs.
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
    if let Some(edit) = body.message.clone() {
        data["body"]["params"]["message"] = edit;

        let method = data["body"]["method"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let policy = data["policy"].as_str().unwrap_or("default").to_string();
        let mut params = data["body"]["params"].clone();
        if let Some(reason) = rescreen_edit(&state.gateway, &policy, &method, &mut params).await {
            data["body"]["params"] = params;
            let _ = state
                .broker
                .append_event(
                    &id,
                    &NewTaskEvent {
                        timestamp: Utc::now(),
                        event_type: "task_approval_edit_blocked".to_string(),
                        details: json!({ "note": body.note, "reason": reason }),
                    },
                )
                .await;
            let updated = match state
                .broker
                .apply(&id, UpstreamEvent::Frame(TaskState::Rejected))
                .await
            {
                Ok(r) => r,
                Err(e) => return internal_error(e.to_string()),
            };
            state
                .gateway
                .metrics
                .task_transition(&updated.agent_id, "rejected");
            state.gateway.metrics.task_active_dec(&updated.agent_id);
            record_approval_ledger(
                &state.gateway,
                &ctx,
                &tenant,
                &id,
                &record.agent_id,
                "rejected",
                &request_id,
            );
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": { "type": "approval_edit_blocked", "detail": reason },
                    "task": task_json(&updated),
                })),
            )
                .into_response();
        }
        data["body"]["params"] = params;
    }

    if let Err(e) = state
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
        tracing::warn!(
            target: "synapse::tasks",
            task_id = %id,
            error = %e,
            "failed to record approval hand-off event"
        );
    }

    let updated = match state
        .broker
        .apply(&id, UpstreamEvent::Frame(TaskState::Working))
        .await
    {
        Ok(r) => r,
        Err(e) => return internal_error(e.to_string()),
    };
    state
        .gateway
        .metrics
        .task_transition(&updated.agent_id, "working");
    record_approval_ledger(
        &state.gateway,
        &ctx,
        &tenant,
        &id,
        &record.agent_id,
        "approved",
        &request_id,
    );

    Json(json!({ "task": task_json(&updated), "decision": "approved" })).into_response()
}

/// `POST /internal/tasks/{id}/reject` — consumes the parked request (same
/// single-shot arbiter `approve` uses, so an approve/reject race resolves
/// exactly once too) and transitions the task to `Rejected`.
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

    match state.broker.take_parked(&id).await {
        Ok(Some(_)) => {}
        Ok(None) => return conflict("already_resolved", "task is no longer awaiting a decision"),
        Err(e) => return internal_error(e.to_string()),
    }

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

    let updated = match state
        .broker
        .apply(&id, UpstreamEvent::Frame(TaskState::Rejected))
        .await
    {
        Ok(r) => r,
        Err(e) => return internal_error(e.to_string()),
    };
    state
        .gateway
        .metrics
        .task_transition(&updated.agent_id, "rejected");
    state.gateway.metrics.task_active_dec(&updated.agent_id);
    record_approval_ledger(
        &state.gateway,
        &ctx,
        &tenant,
        &id,
        &record.agent_id,
        "rejected",
        &request_id,
    );

    Json(json!({ "task": task_json(&updated), "decision": "rejected" })).into_response()
}

fn parse_rfc3339(s: &str) -> Result<chrono::DateTime<Utc>, String> {
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| format!("invalid `since` timestamp {s:?}: {e}"))
}
