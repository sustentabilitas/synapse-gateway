//! Data-plane A2A JSON-RPC 2.0 and SSE proxy (`POST /a2a/agents/{id}`).
//!
//! Enforces JSON-RPC 2.0 single-request envelope validation, `GuardEngine`
//! input/output screening (`GuardLane::A2a`), verified `x-synapse-*` identity
//! header stamping, `synapse_a2a_*` metrics, and `a2a_call` ledger rows.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::rejection::BytesRejection;
use axum::extract::{DefaultBodyLimit, Path, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use serde_json::{json, Map, Value};
use synapse_a2a::{is_valid_agent_id, A2aRegistry};
use synapse_task_store::{NewTaskEvent, ParkedRequest, TaskState, TaskStoreError};

use crate::error::GatewayError;
use crate::extensions::{ExtensionRequest, ExtensionSurface, ExtensionTarget, ExtensionVerdict};
use crate::gateway::{Gateway, GatewaySnapshot, RequestCtx};
use crate::guard::leaves::{a2a_request_leaves, a2a_result_leaves};
use crate::guard::output::worse_outcome;
use crate::guard::{GuardDecision, GuardEngine, GuardLane};
use crate::ledger::UsageEntry;
use crate::quotas::{QuotaCheck, QuotaLease, QuotaSurface, QuotaTarget};
use crate::server::{stamped_ctx_from_extensions, SharedRequestTraceMeta};
use crate::tasks::events::{EventLog, FRAME_EVENT_TYPE};
use crate::tasks::lease::{live_owner_id, LeaseGuard};
use crate::tasks::machine::{derive_event_from_envelope, NewTask, TaskBroker, UpstreamEvent};
use crate::tasks::rewrite::{extract_upstream_task_id, rewrite_inbound, rewrite_outbound};

/// Maximum request and unary response body size (`16 MiB`).
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
/// Maximum size of a request parked for approval (Task 14, spec §5.5):
/// `1 MiB`, far below `MAX_BODY_BYTES` — an approval-gated action payload is
/// not a bulk upload. A body over this cap is refused with `-32001`, never
/// silently truncated: a resumption worker (Task 16) must never replay a
/// request it was never shown as truncated.
///
/// `pub(crate)` (fix round 1, Important 6): `tasks/dispatch.rs`'s own
/// `record_dispatch_result` reuses this exact constant and convention to
/// cap the upstream *response* it records, rather than inventing a second,
/// potentially-drifting cap.
pub(crate) const MAX_PARKED_BODY_BYTES: usize = 1024 * 1024;
/// Maximum buffered size of a single SSE frame (`4 MiB`).
const MAX_SSE_FRAME_BYTES: usize = 4 * 1024 * 1024;
/// Slice granularity when feeding incoming network chunks into the SSE buffer.
const SSE_FEED_SLICE_BYTES: usize = 64 * 1024;
/// Total ceiling for long-lived A2A SSE streams (`3600s`).
const STREAM_TOTAL_TIMEOUT: Duration = Duration::from_secs(3600);
/// Maximum length of a JSON-RPC `method` name in bytes.
const MAX_METHOD_LEN: usize = 128;
const JSONRPC_QUOTA_EXCEEDED_CODE: i64 = -32004;

/// JSON-RPC methods that open or resume an SSE event stream.
const STREAMING_METHODS: &[&str] = &[
    "message/stream",
    "tasks/sendSubscribe",
    "tasks/resubscribe",
    "SendStreamingMessage",
    "SubscribeToTask",
];

/// The streaming methods that open a *new* stream, treated identically to
/// `message/send` for task resolution/creation (spec §5.2/§5.6): each needs
/// a task id to append its SSE frames against in the event log (Task 10).
/// `tasks/resubscribe` is deliberately excluded — it resumes a stream
/// already tied to an existing task id rather than opening one, and serving
/// it from the stored log is Task 11's job, not this one's.
const STREAM_OPENING_METHODS: &[&str] = &[
    "message/stream",
    "tasks/sendSubscribe",
    "SendStreamingMessage",
    "SubscribeToTask",
];

/// The only methods the CRD's `requiresApproval` flag (Task 14) does not
/// park: `tasks/get`/`tasks/cancel` merely query or cancel a task's own
/// already-brokered record rather than dispatching a new agent *action*,
/// `agent/authenticatedExtendedCard` only refreshes the served card, and
/// `tasks/resubscribe` only resumes an existing stream's replay — it must
/// never flip a task to `InputRequired` on what the caller sees as a
/// read-only resumption. Deliberately a denylist, not an allowlist like
/// the superseded `method == "message/send" ||
/// STREAM_OPENING_METHODS.contains(..)` predicate this replaces: an
/// allowlist silently excludes every custom method too, which is exactly
/// the hole `approve_match_on_a_custom_method_blocks_instead_of_
/// forwarding` exists to close — an operator who declared every call to
/// this agent needs a human must have `custom/execute` parked (or, with
/// no task to park against, blocked) exactly like `message/send`.
///
/// `tasks/resubscribe` is *not* always handled earlier in this handler
/// the way `tasks/pushNotificationConfig/*` always is — its own early
/// return (just above, in the main handler) fires only under
/// `TasksMode::Broker`; under `Mirror` it deliberately falls through to
/// the ordinary forwarding path below, the same as `tasks/get` — so it
/// must be named here too, matching `guard/leaves.rs`'s own
/// `A2A_CONTROL_METHODS`, which already includes it alongside `tasks/get`/
/// `tasks/cancel` and the push-config methods for exactly this reason.
const A2A_QUERY_CONTROL_METHODS: &[&str] = &[
    "tasks/get",
    "tasks/cancel",
    "tasks/resubscribe",
    "agent/authenticatedExtendedCard",
];

#[derive(Clone)]
struct A2aProxyState {
    gateway: Arc<Gateway>,
    registry: Arc<A2aRegistry>,
    unary_client: Result<reqwest::Client, String>,
    stream_client: Result<reqwest::Client, String>,
}

/// Router mounting `POST /a2a/agents/{id}` with a `16 MiB` body limit.
pub fn a2a_proxy_router(gateway: Arc<Gateway>, registry: Arc<A2aRegistry>) -> Router {
    let connect_and_unary_timeout = gateway.timeouts.first_chunk;
    let unary_client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(connect_and_unary_timeout)
        .build()
        .map_err(|e| e.to_string());
    let stream_client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(connect_and_unary_timeout)
        .timeout(STREAM_TOTAL_TIMEOUT)
        .build()
        .map_err(|e| e.to_string());

    Router::new()
        .route(
            "/a2a/agents/{id}",
            post(proxy_a2a_agent).layer(DefaultBodyLimit::max(MAX_BODY_BYTES)),
        )
        .with_state(A2aProxyState {
            gateway,
            registry,
            unary_client,
            stream_client,
        })
}

/// Axum middleware enforcing `AccessPolicy` across A2A discovery routes
/// (`/.well-known/a2a-agent-catalog.json`, `/a2a/agents/{id}/.well-known/agent-card.json`,
/// and `/a2a/agents/{id}/resolve`).
pub async fn a2a_discovery_rbac_middleware(
    State(gateway): State<Arc<Gateway>>,
    req: Request,
    next: Next,
) -> Response {
    let (mut ctx, request_id) =
        stamped_ctx_from_extensions(req.extensions(), req.headers(), &gateway.default_tenant);
    let snap = gateway.snapshot();
    let policy = &snap.access_policy;
    let extensions = &snap.extensions;
    let ext_active = extensions.is_active_for(ExtensionSurface::A2a);
    let quotas_active = snap.quota_policy.is_enforcing();
    if !policy.is_enforcing() && !ext_active && !quotas_active {
        return next.run(req).await;
    }

    ctx.tenant = ctx.tenant.filter(|s| !s.is_empty());
    let mut tenant = ctx
        .tenant
        .as_deref()
        .unwrap_or(&gateway.default_tenant)
        .to_string();

    if matches!(*req.method(), Method::GET | Method::HEAD)
        && req.uri().path() == "/.well-known/a2a-agent-catalog.json"
    {
        if ext_active {
            let ext_req = ExtensionRequest {
                request_id: &request_id,
                surface: ExtensionSurface::A2a,
                operation: "catalog",
                method: req.method().as_str(),
                path: "/.well-known/a2a-agent-catalog.json",
                default_tenant: &gateway.default_tenant,
                target: ExtensionTarget::default(),
                inbound_headers: req.headers(),
            };
            match extensions.evaluate(ctx, &ext_req, &gateway.metrics).await {
                ExtensionVerdict::Allow(mut updated_ctx) => {
                    updated_ctx.tenant = updated_ctx.tenant.filter(|s| !s.is_empty());
                    if let Some(tm) = req.extensions().get::<SharedRequestTraceMeta>() {
                        tm.record_ctx(&updated_ctx, &gateway.default_tenant);
                    }
                    tenant = updated_ctx
                        .tenant
                        .as_deref()
                        .unwrap_or(&gateway.default_tenant)
                        .to_string();
                    ctx = updated_ctx;
                }
                ExtensionVerdict::Deny { .. } => return StatusCode::FORBIDDEN.into_response(),
                ExtensionVerdict::Unavailable { .. } => {
                    return StatusCode::SERVICE_UNAVAILABLE.into_response()
                }
            }
        }

        let mut quota_lease = match gateway.quota_tracker.acquire_observed(
            &snap.quota_policy,
            &QuotaCheck {
                surface: QuotaSurface::A2a,
                default_tenant: &gateway.default_tenant,
                ctx: &ctx,
                target: QuotaTarget::default(),
                estimated_input_tokens: 0,
            },
            &gateway.metrics,
        ) {
            Ok(lease) => lease,
            Err(rej) => return GatewayError::from(rej).into_response(),
        };

        if !policy.is_enforcing() {
            let resp = next.run(req).await;
            quota_lease.record_usage(0, 0.0);
            return resp;
        }

        let is_head = req.method() == Method::HEAD;
        let mut resp = next.run(req).await;
        if resp.status() != StatusCode::OK {
            return resp;
        }
        if is_head {
            resp.headers_mut().remove(header::CONTENT_LENGTH);
            quota_lease.record_usage(0, 0.0);
            return resp;
        }
        let (mut parts, body) = resp.into_parts();
        let Ok(bytes) = axum::body::to_bytes(body, MAX_BODY_BYTES).await else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        let Ok(mut catalog) = serde_json::from_slice::<synapse_a2a::A2aCatalog>(&bytes) else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        catalog
            .agents
            .retain(|a| policy.allows_a2a_agent(&ctx, &tenant, &a.id));
        let Ok(filtered) = serde_json::to_vec(&catalog) else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        parts.headers.remove(header::CONTENT_LENGTH);
        quota_lease.record_usage(0, 0.0);
        return Response::from_parts(parts, Body::from(filtered));
    }

    if matches!(*req.method(), Method::GET | Method::HEAD) {
        if let Some((raw_id, op)) = extract_a2a_discovery_target(req.uri().path()) {
            let Some(id) = percent_decode_segment(raw_id) else {
                return StatusCode::BAD_REQUEST.into_response();
            };
            if !is_valid_agent_id(&id) {
                return StatusCode::BAD_REQUEST.into_response();
            }
            if policy.is_enforcing() {
                if !policy.allows_a2a_agent(&ctx, &tenant, &id) {
                    gateway.metrics.rbac_decision("a2a", "deny");
                    return StatusCode::FORBIDDEN.into_response();
                }
                gateway.metrics.rbac_decision("a2a", "allow");
            }
            if ext_active {
                let req_path = req.uri().path().to_string();
                let req_method = req.method().as_str().to_string();
                let ext_req = ExtensionRequest {
                    request_id: &request_id,
                    surface: ExtensionSurface::A2a,
                    operation: op,
                    method: &req_method,
                    path: &req_path,
                    default_tenant: &gateway.default_tenant,
                    target: ExtensionTarget {
                        agent_id: Some(id.clone()),
                        ..Default::default()
                    },
                    inbound_headers: req.headers(),
                };
                match extensions.evaluate(ctx, &ext_req, &gateway.metrics).await {
                    ExtensionVerdict::Allow(mut updated_ctx) => {
                        updated_ctx.tenant = updated_ctx.tenant.filter(|s| !s.is_empty());
                        if let Some(tm) = req.extensions().get::<SharedRequestTraceMeta>() {
                            tm.record_ctx(&updated_ctx, &gateway.default_tenant);
                        }
                        ctx = updated_ctx;
                    }
                    ExtensionVerdict::Deny { .. } => return StatusCode::FORBIDDEN.into_response(),
                    ExtensionVerdict::Unavailable { .. } => {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response()
                    }
                }
            }
            let mut quota_lease = match gateway.quota_tracker.acquire_observed(
                &snap.quota_policy,
                &QuotaCheck {
                    surface: QuotaSurface::A2a,
                    default_tenant: &gateway.default_tenant,
                    ctx: &ctx,
                    target: QuotaTarget {
                        a2a_agent: Some(&id),
                        ..Default::default()
                    },
                    estimated_input_tokens: 0,
                },
                &gateway.metrics,
            ) {
                Ok(lease) => lease,
                Err(rej) => return GatewayError::from(rej).into_response(),
            };
            let resp = next.run(req).await;
            quota_lease.record_usage(0, 0.0);
            return resp;
        }
    }

    next.run(req).await
}

fn extract_a2a_discovery_target(path: &str) -> Option<(&str, &'static str)> {
    let rest = path.strip_prefix("/a2a/agents/")?;
    if let Some(seg) = rest.strip_suffix("/.well-known/agent-card.json") {
        return (!seg.contains('/')).then_some((seg, "agent_card"));
    }
    if let Some(seg) = rest.strip_suffix("/resolve") {
        return (!seg.contains('/')).then_some((seg, "resolve"));
    }
    None
}

fn percent_decode_segment(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hi = *bytes.get(i + 1).and_then(hex_nibble)?;
            let lo = *bytes.get(i + 2).and_then(hex_nibble)?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn hex_nibble(b: &u8) -> Option<&'static u8> {
    const NIBBLES: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
    let idx = match *b {
        b'0'..=b'9' => (b - b'0') as usize,
        b'a'..=b'f' => (b - b'a' + 10) as usize,
        b'A'..=b'F' => (b - b'A' + 10) as usize,
        _ => return None,
    };
    NIBBLES.get(idx)
}

async fn proxy_a2a_agent(
    State(state): State<A2aProxyState>,
    extensions: axum::http::Extensions,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let started = Instant::now();
    let (mut ctx, request_id) =
        stamped_ctx_from_extensions(&extensions, &headers, &state.gateway.default_tenant);
    ctx.tenant = ctx.tenant.filter(|s| !s.is_empty());
    let mut tenant = ctx
        .tenant
        .as_deref()
        .unwrap_or(&state.gateway.default_tenant)
        .to_string();

    if !is_valid_agent_id(&id) {
        return jsonrpc_error_response(
            StatusCode::BAD_REQUEST,
            &request_id,
            Value::Null,
            -32600,
            "Invalid Request: malformed agent id",
            None,
            None,
        );
    }

    let raw_bytes = match body {
        Ok(b) => b,
        Err(rej) if rej.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return jsonrpc_error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &request_id,
                Value::Null,
                -32600,
                "Invalid Request: body exceeds 16 MiB limit",
                None,
                None,
            );
        }
        Err(_) => {
            return jsonrpc_error_response(
                StatusCode::BAD_REQUEST,
                &request_id,
                Value::Null,
                -32700,
                "Parse error",
                None,
                None,
            );
        }
    };

    let parsed: Value = match serde_json::from_slice(&raw_bytes) {
        Ok(v) => v,
        Err(_) => {
            return jsonrpc_error_response(
                StatusCode::BAD_REQUEST,
                &request_id,
                Value::Null,
                -32700,
                "Parse error",
                None,
                None,
            );
        }
    };

    let ValidatedJsonRpc {
        mut obj,
        method,
        rpc_id,
    } = match validate_jsonrpc_request(parsed) {
        Ok(valid) => valid,
        Err(JsonRpcInvalid { rpc_id, message }) => {
            return jsonrpc_error_response(
                StatusCode::BAD_REQUEST,
                &request_id,
                rpc_id,
                -32600,
                message,
                None,
                None,
            );
        }
    };

    let accept_sse = headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|s| s.to_ascii_lowercase().contains("text/event-stream"));
    let wants_stream = accept_sse || STREAMING_METHODS.contains(&method.as_str());
    let initial_mode = if wants_stream { "stream" } else { "unary" };

    let snap = state.gateway.snapshot();
    let route = format!("a2a:{id}");
    let access_policy = &snap.access_policy;
    if access_policy.is_enforcing() {
        if !access_policy.allows_a2a_agent(&ctx, &tenant, &id) {
            state.gateway.metrics.rbac_decision("a2a", "deny");
            state.gateway.metrics.a2a_request(
                &id,
                &method,
                initial_mode,
                "denied",
                started.elapsed().as_secs_f64(),
            );
            enqueue_a2a_usage(
                &state.gateway,
                &snap,
                &ctx,
                &tenant,
                &id,
                &route,
                &request_id,
                "denied",
                None,
            );
            return jsonrpc_error_response(
                StatusCode::FORBIDDEN,
                &request_id,
                rpc_id,
                -32005,
                &format!("Access to A2A agent '{id}' denied by policy"),
                None,
                None,
            );
        }
        state.gateway.metrics.rbac_decision("a2a", "allow");
    }

    if snap.extensions.is_active_for(ExtensionSurface::A2a) {
        let req_path = format!("/a2a/agents/{id}");
        let ext_req = ExtensionRequest {
            request_id: &request_id,
            surface: ExtensionSurface::A2a,
            operation: &method,
            method: "POST",
            path: &req_path,
            default_tenant: &state.gateway.default_tenant,
            target: ExtensionTarget {
                agent_id: Some(id.clone()),
                ..Default::default()
            },
            inbound_headers: &headers,
        };
        match snap
            .extensions
            .evaluate(ctx.clone(), &ext_req, &state.gateway.metrics)
            .await
        {
            ExtensionVerdict::Allow(mut updated_ctx) => {
                updated_ctx.tenant = updated_ctx.tenant.filter(|s| !s.is_empty());
                if let Some(tm) = extensions.get::<SharedRequestTraceMeta>() {
                    tm.record_ctx(&updated_ctx, &state.gateway.default_tenant);
                }
                tenant = updated_ctx
                    .tenant
                    .as_deref()
                    .unwrap_or(&state.gateway.default_tenant)
                    .to_string();
                ctx = updated_ctx;
            }
            ExtensionVerdict::Deny { reason, .. } => {
                state.gateway.metrics.a2a_request(
                    &id,
                    &method,
                    initial_mode,
                    "denied",
                    started.elapsed().as_secs_f64(),
                );
                enqueue_a2a_usage(
                    &state.gateway,
                    &snap,
                    &ctx,
                    &tenant,
                    &id,
                    &route,
                    &request_id,
                    "denied",
                    None,
                );
                return jsonrpc_error_response(
                    StatusCode::FORBIDDEN,
                    &request_id,
                    rpc_id,
                    -32005,
                    &reason,
                    None,
                    None,
                );
            }
            ExtensionVerdict::Unavailable { extension } => {
                state.gateway.metrics.a2a_request(
                    &id,
                    &method,
                    initial_mode,
                    "blocked",
                    started.elapsed().as_secs_f64(),
                );
                enqueue_a2a_usage(
                    &state.gateway,
                    &snap,
                    &ctx,
                    &tenant,
                    &id,
                    &route,
                    &request_id,
                    "error",
                    None,
                );
                return jsonrpc_error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    &request_id,
                    rpc_id,
                    -32002,
                    &format!("Service extension '{extension}' unavailable"),
                    None,
                    None,
                );
            }
        }
    }

    let (a2a_span, a2a_scope) = crate::trace_ctx::start_span_or_child(
        state.gateway.tracer(),
        "a2a.invoke",
        opentelemetry::trace::SpanKind::Client,
        vec![
            opentelemetry::KeyValue::new("a2a.agent_id", id.clone()),
            opentelemetry::KeyValue::new("a2a.method", method.clone()),
            opentelemetry::KeyValue::new("synapse.tenant", tenant.clone()),
        ],
    );

    let telemetry = A2aTelemetryCtx {
        gateway: &state.gateway,
        snap: &snap,
        ctx: &ctx,
        tenant: &tenant,
        agent_id: &id,
        route: &route,
        method: &method,
        request_id: &request_id,
        started,
        span: parking_lot::Mutex::new(Some(a2a_span)),
        task: parking_lot::Mutex::new(None),
    };

    let Some(agent) = state.registry.resolve(&id) else {
        telemetry.finish_span("not_found");
        return jsonrpc_error_response(
            StatusCode::NOT_FOUND,
            &request_id,
            rpc_id,
            -32004,
            &format!("Unknown A2A agent '{id}'"),
            None,
            None,
        );
    };

    // `tasks/pushNotificationConfig/*` (spec §5.8, Task 8): handled by the
    // gateway and never forwarded upstream, beside `STREAMING_METHODS`'s own
    // method-name check above — Synapse owns this state because Synapse owns
    // the task record it is keyed against, so there is nothing upstream to
    // forward to. Dispatched after RBAC/extension admission (both already
    // ran above) but before quota and guard: these four calls make no
    // upstream call and cost no tokens, so neither applies. `task_broker`
    // being `None` (the default, `TasksMode::Disabled`) means no task could
    // possibly exist, so every call here reports `TaskNotFound` — the same
    // outcome an unknown task id produces when a broker *is* configured.
    if crate::tasks::push::PUSH_CONFIG_METHODS.contains(&method.as_str()) {
        let params = obj.get("params").cloned().unwrap_or(Value::Null);
        let outcome = match state.gateway.task_broker.as_ref() {
            Some(broker) => {
                crate::tasks::push::handle_push_config_method(
                    broker, &method, &tenant, &id, &params,
                )
                .await
            }
            None => Err(GatewayError::TaskNotFound(
                crate::tasks::push::extract_task_id(&params)
                    .unwrap_or_else(|| "unknown".to_string()),
            )),
        };
        return match outcome {
            Ok(result) => {
                telemetry.record("unary", "ok", "ok").await;
                jsonrpc_success_response(&request_id, rpc_id, result)
            }
            Err(GatewayError::TaskNotFound(task_id)) => {
                telemetry.record("unary", "not_found", "error").await;
                jsonrpc_error_response(
                    StatusCode::NOT_FOUND,
                    &request_id,
                    rpc_id,
                    -32001,
                    &format!("Task '{task_id}' not found"),
                    None,
                    None,
                )
            }
            Err(err) => {
                telemetry.record("unary", "bad_request", "error").await;
                jsonrpc_error_response(
                    StatusCode::BAD_REQUEST,
                    &request_id,
                    rpc_id,
                    -32602,
                    &err.to_string(),
                    None,
                    None,
                )
            }
        };
    }

    // `tasks/resubscribe` (Task 11, spec §5.14): under `TasksMode::Broker`,
    // served entirely from Synapse's own event log — never forwarded
    // upstream, never guard-scanned (there is no new content to screen,
    // only stored frames already screened the first time they were
    // forwarded), and never metered: a replay must acquire no quota lease
    // and write no ledger row, so this returns before either the quota
    // lease (below) or the guard decision is ever reached. Gated on
    // `broker.mode() == TasksMode::Broker` specifically, not merely
    // `task_broker.is_some()`: `Mirror` falls through to
    // `resolve_existing_task_context`'s own `"tasks/resubscribe"` arm
    // (above) and the ordinary forwarding path below, exactly like
    // `tasks/get` — Mirror keeps no replay log, so there is nothing here to
    // serve locally.
    if method == "tasks/resubscribe" {
        if let Some(broker) = state.gateway.task_broker.as_ref() {
            if broker.mode() == crate::tasks::TasksMode::Broker {
                let params = obj.get("params").cloned().unwrap_or(Value::Null);
                return handle_broker_resubscribe(
                    &state.gateway,
                    broker,
                    &id,
                    &tenant,
                    &request_id,
                    rpc_id,
                    &params,
                    &telemetry,
                    started,
                )
                .await;
            }
        }
    }

    // Mirror-mode task resolution (spec §5.2/§5.6): gated entirely behind
    // `task_broker` being `Some`, which is itself `None` under
    // `TasksMode::Disabled` (the default) — so `Disabled` allocates no task
    // id, touches no store, and runs no rewriting pass, exactly as before
    // Task 7. Only a task Synapse *already* brokered is resolved here,
    // before quota/guard admission, so a quota-deny or guard-block event
    // below has an existing record to apply to (a continuation turn). A
    // brand-new `message/send` is minted only after admission succeeds —
    // see the `create_task_after_admission` call below, and its own docs
    // for why creation cannot happen here.
    // `no_id_present` gates the creation fallback below: only a call that
    // carried no task id at all (a fresh `message/send` turn) may mint one.
    // An id that *was* present but unknown to the store (`UnknownId`) must
    // never fall into that fallback — see `ExistingTaskLookup`'s docs for
    // the regression this distinction fixes.
    let mut no_id_present = false;
    // Task 17 (spec §5.7): whether this call, once admission below actually
    // lets it reach upstream, must claim `telemetry.task()`'s lease.
    // `ExistingTaskLookup::Found` alone is not enough — `apply_on_response`
    // governs only the *unary* apply (`handle_unary_response`'s call
    // site); it is not, as a prior round's report claimed, "the exact
    // 'does this call drive the state machine' predicate". On the SSE
    // path, state is driven by `LifecycleWork::apply` unconditionally
    // whenever a task is resolved for the stream (gated solely on
    // `task_id_for_stream.is_some()`, independent of `apply_on_response`)
    // — so `tasks/resubscribe` under `TasksMode::Mirror` (`apply_on_
    // response: false`, since it never answers locally) still opens a
    // live upstream stream and mutates the task's state once it falls
    // through to ordinary forwarding, which is precisely the "replica
    // brokering a live upstream stream" spec §5.7 names first.
    //
    // Important 1 (Task 17 fix round 1): widen, not narrow the prose —
    // the predicate is `apply_on_response || (task resolved and the call
    // may open a stream)`, computed here as `task.apply_on_response ||
    // wants_stream` (`wants_stream` is this same request's own "accept:
    // text/event-stream, or a `STREAMING_METHODS` method" signal,
    // computed above, and `STREAMING_METHODS` already includes `tasks/
    // resubscribe`). A rule that excludes the clearest instance of
    // §5.7's live-stream broker is not a rule worth documenting.
    //
    // Deliberately *not* set here for the creation fallback further down
    // (`create_task_after_admission`): a task this very call is about to
    // mint cannot be raced by anything else at `resolve_existing_task_
    // context` time — no other caller can yet know an id that does not
    // exist until this request creates it. Important 2 sets it
    // separately, right where that task is actually minted, for the
    // stream-opening creation case specifically (see that block below).
    let mut wants_live_lease = false;
    if let Some(broker) = state.gateway.task_broker.as_ref() {
        let mut null_params = Value::Null;
        let params_mut = obj.get_mut("params").unwrap_or(&mut null_params);
        match resolve_existing_task_context(broker, &method, &tenant, &id, params_mut).await {
            ExistingTaskLookup::Found(task) => {
                wants_live_lease = task.apply_on_response || wants_stream;
                telemetry.set_task(task);
            }
            ExistingTaskLookup::NoIdPresent => no_id_present = true,
            ExistingTaskLookup::UnknownId => {}
        }
    }

    let mut quota_lease = match state.gateway.quota_tracker.acquire_observed(
        &snap.quota_policy,
        &QuotaCheck {
            surface: QuotaSurface::A2a,
            default_tenant: &state.gateway.default_tenant,
            ctx: &ctx,
            target: QuotaTarget {
                a2a_agent: Some(&agent.id),
                ..Default::default()
            },
            estimated_input_tokens: 0,
        },
        &state.gateway.metrics,
    ) {
        Ok(lease) => lease,
        Err(rej) => {
            // Only a call that drives the state machine can reject the task
            // over quota — a `tasks/get` query that happens to get
            // rate-limited must never transition (let alone terminate) the
            // task it was only asking about.
            if let Some(task) = telemetry.task().filter(|t| t.apply_on_response) {
                apply_broker_event_and_record_metrics(
                    &state.gateway,
                    &agent.id,
                    &task.synapse_id,
                    UpstreamEvent::QuotaDenied,
                )
                .await;
            }
            telemetry
                .record(initial_mode, "rate_limited", "rate_limited")
                .await;
            let mut resp = jsonrpc_error_response(
                StatusCode::TOO_MANY_REQUESTS,
                &request_id,
                rpc_id,
                JSONRPC_QUOTA_EXCEEDED_CODE,
                &format!("quota exceeded: {}", rej.message),
                None,
                None,
            );
            let retry_after = rej.retry_after_secs.max(1).to_string();
            if let Ok(hv) = HeaderValue::from_str(&retry_after) {
                resp.headers_mut().insert(header::RETRY_AFTER, hv);
            }
            if let Ok(hv) = HeaderValue::from_str(&rej.policy) {
                resp.headers_mut().insert("x-synapse-quota-policy", hv);
            }
            return resp;
        }
    };

    let policy = agent.policy.as_deref().unwrap_or("default");

    let guard_decision = {
        let mut null_params = Value::Null;
        let params_mut = obj.get_mut("params").unwrap_or(&mut null_params);
        let segments = a2a_request_leaves(&method, params_mut);
        if segments.is_empty() {
            Ok(GuardDecision::default())
        } else {
            state
                .gateway
                .guard_lane(
                    &snap,
                    &route,
                    Some(policy),
                    GuardLane::A2a,
                    segments,
                    &ctx,
                    &request_id,
                    Some(&mut quota_lease),
                )
                .await
        }
    };

    // `Action::Notify` (Task 13) matches whose event has nowhere to go yet:
    // a brand-new `message/send` with no id is not brokered until *after*
    // guard admission succeeds (the Mirror-mode task creation block further
    // down), so at screening time — right below — there is no task to key
    // the event against. Carrying `d.notify_scanners` forward to fire once
    // that block has (maybe) minted one, rather than silently dropping the
    // notify for exactly the first-turn case it matters most for.
    let mut pending_notify: Option<Vec<String>> = None;
    // `Action::Approve` (Task 14, spec §5.5): names of scanners whose match
    // wants the request parked for human approval instead of forwarded.
    // Unlike `pending_notify`, this never needs a deferral slot of its own —
    // the park check below runs *after* Mirror-mode task creation, by which
    // point a task exists whenever one ever will for this request. Every
    // non-`Ok` arm of the match below returns, so this is always assigned
    // by the time it is read after the match.
    let approve_scanners: Vec<String>;

    let input_masked = match guard_decision {
        Ok(d) => {
            // Forward unchanged (this arm never masks or blocks the request
            // on its own — only `d.masked`, driven solely by `Action::Mask`
            // matches, does that). Fire the notify immediately when a task
            // already exists (a continuation carrying a known task id);
            // otherwise defer to `pending_notify` below. These two cases are
            // mutually exclusive by construction — `telemetry.task()` is
            // either `Some` here (fire now) or `None` (defer) — so between
            // this arm and the deferred fire after task creation, a notify
            // match fires exactly once, never twice.
            if !d.notify_scanners.is_empty() {
                match (telemetry.task(), state.gateway.task_broker.as_ref()) {
                    (Some(task), Some(broker)) => {
                        fire_notify_event(broker, &task.synapse_id, policy, &d.notify_scanners)
                            .await;
                    }
                    _ => pending_notify = Some(d.notify_scanners.clone()),
                }
            }
            approve_scanners = d.approve_scanners;
            d.masked
        }
        Err(GatewayError::ContentBlocked {
            policy,
            scanners,
            patterns,
        }) => {
            // Same reasoning as the quota branch above: a blocked
            // `tasks/get` query must not reject the task it was only
            // asking about.
            if let Some(task) = telemetry.task().filter(|t| t.apply_on_response) {
                apply_broker_event_and_record_metrics(
                    &state.gateway,
                    &agent.id,
                    &task.synapse_id,
                    UpstreamEvent::GuardBlocked,
                )
                .await;
            }
            telemetry.record(initial_mode, "blocked", "blocked").await;
            return jsonrpc_error_response(
                StatusCode::BAD_REQUEST,
                &request_id,
                rpc_id,
                -32001,
                &format!("Request blocked by content policy '{policy}'"),
                Some(json!({
                    "type": "content_policy_violation",
                    "policy": policy,
                    "scanners": scanners,
                    "patterns": patterns,
                })),
                Some("blocked"),
            );
        }
        Err(GatewayError::GuardUnavailable { policy }) => {
            telemetry.record(initial_mode, "blocked", "error").await;
            return jsonrpc_error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                &request_id,
                rpc_id,
                -32002,
                &format!("Guardrail policy '{policy}' unavailable"),
                None,
                None,
            );
        }
        Err(_) => {
            telemetry.record(initial_mode, "blocked", "error").await;
            return jsonrpc_error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &request_id,
                rpc_id,
                -32603,
                "Internal guardrail error",
                None,
                None,
            );
        }
    };

    // Mirror-mode task creation (spec §5.2/§5.3, Finding 1): only now, after
    // both quota and guard admission have succeeded, does a `message/send`
    // carrying no id at all get a record — `resolve_existing_task_context`
    // above only ever looked one up. A request that never gets brokered
    // (blocked, rate-limited) must leave no trace in `a2a_tasks`, because
    // nothing was ever brokered. Gated on `no_id_present`, not merely
    // `telemetry.task().is_none()`: a `message/send` carrying an id that is
    // simply unknown to the store (stale, evicted, or never Synapse's to
    // begin with) must pass through untranslated, never mint a substitute
    // task the client never asked for.
    if telemetry.task().is_none() && no_id_present {
        if let Some(broker) = state.gateway.task_broker.as_ref() {
            if method == "message/send" || STREAM_OPENING_METHODS.contains(&method.as_str()) {
                if let Some(task) = create_task_after_admission(broker, &agent.id, &tenant).await {
                    state
                        .gateway
                        .metrics
                        .task_transition(&agent.id, "submitted");
                    state.gateway.metrics.task_active_inc(&agent.id);
                    // Important 2 (Task 17 fix round 1): a stream-opening
                    // creation call publishes this brand-new Synapse id to
                    // the client in its very first frame and then keeps
                    // driving the task's state for as long as the stream
                    // stays open — minutes, not the instant a unary
                    // `message/send` creation call takes. "No other caller
                    // can yet know an id that does not exist until this
                    // request creates it" (the reasoning that keeps
                    // `wants_live_lease` false for an *ordinary* creation,
                    // above) stops being true the moment the first SSE
                    // frame reaches the client: a continuation on this id
                    // can now acquire the lease cleanly (`lease_owner` is
                    // still `NULL`) and broker concurrently with this
                    // still-open creating stream.
                    //
                    // Important 3 (fix round 2): `STREAM_OPENING_METHODS.
                    // contains(&method)` is narrower than the resolved
                    // path's own predicate at `wants_live_lease = task.
                    // apply_on_response || wants_stream` above — it misses
                    // a `message/send` carrying `Accept: text/event-
                    // stream`, which `wants_stream` already accounts for
                    // (`accept_sse || STREAMING_METHODS.contains(...)`) and
                    // which the SSE response branch further down admits
                    // with no method check at all once the upstream answers
                    // `text/event-stream`. That left exactly such a call
                    // driving state via `LifecycleWork::apply` with no
                    // lease for up to `STREAM_TOTAL_TIMEOUT` on an id
                    // already published to the client — Important 2 from
                    // the last round, arriving by a sibling method. Using
                    // `wants_stream` here instead is strictly wider than
                    // `STREAM_OPENING_METHODS` (a subset of
                    // `STREAMING_METHODS`, which `wants_stream` already
                    // includes) and matches the resolved path's predicate
                    // exactly, while a plain unary `message/send` creation
                    // (no `Accept: text/event-stream`, not a `STREAMING_
                    // METHODS` alias) still claims nothing, exactly as
                    // before.
                    wants_live_lease = wants_stream;
                    telemetry.set_task(task);
                }
            }
        }
    }

    // The other half of `pending_notify`'s deferral above: a task now
    // exists (freshly minted by the block just above) iff this request's
    // own notify match had nowhere to go at screening time. If creation
    // above never ran or never produced a task (wrong method, admission
    // never reached this point, `create_task_after_admission` itself
    // failed), `telemetry.task()` is still `None` and this is a no-op —
    // there is still nothing to key the event against, exactly as before
    // this request minted nothing.
    if let Some(scanners) = pending_notify {
        if let (Some(task), Some(broker)) = (telemetry.task(), state.gateway.task_broker.as_ref()) {
            fire_notify_event(broker, &task.synapse_id, policy, &scanners).await;
        }
    }

    // `Action::Approve` (Task 14, spec §5.5) and the CRD's own
    // `requiresApproval` flag: either source means this request must be
    // parked in `InputRequired` with an approval artifact instead of ever
    // reaching upstream — the blocking half of human-in-the-loop, unlike
    // `Notify`'s forward-unchanged behaviour above. The CRD flag is gated
    // on a denylist (`A2A_QUERY_CONTROL_METHODS`), not an allowlist of
    // task-opening methods: every method this agent serves, `custom/
    // execute` included, is an "action" the operator declared needs a
    // human, except the four query/control calls that are never
    // themselves an action. A guard match's own `approve_scanners` carries
    // no such gate at all — it only ever becomes non-empty for a method
    // whose leaves were actually screened.
    let approval_reason: Option<(&'static str, Vec<String>)> = if !approve_scanners.is_empty() {
        Some(("guard_match", approve_scanners))
    } else if agent.requires_approval && !A2A_QUERY_CONTROL_METHODS.contains(&method.as_str()) {
        Some(("agent_requires_approval", Vec::new()))
    } else {
        None
    };

    if let Some((reason, scanners)) = approval_reason {
        match (telemetry.task(), state.gateway.task_broker.as_ref()) {
            (Some(task), Some(broker)) => {
                return handle_approval_park(
                    &telemetry,
                    broker,
                    &task.synapse_id,
                    policy,
                    reason,
                    &scanners,
                    rpc_id,
                    Value::Object(obj),
                    wants_stream,
                    initial_mode,
                )
                .await;
            }
            // No task to park against. Boot/reload validation
            // (`guard::validate::validate_approve_requires_tasks_enabled`)
            // guarantees that whenever any policy's scanner or any agent's
            // `requiresApproval` could reach this point at all,
            // `SYNAPSE_TASKS_MODE` is not `Disabled` — a config that pairs
            // `action = "approve"` (or `requiresApproval: true`) with
            // `Disabled` never boots. So the only way to land here is
            // `task_broker: Some` but no task resolved for *this specific*
            // request: a custom method a guard match can still fire on, or
            // a `message/send`/stream-open call carrying a task id unknown
            // to the store (`ExistingTaskLookup::UnknownId` deliberately
            // never falls into the creation fallback — see its own docs).
            // Approve cannot be honoured without somewhere durable to park
            // it, so this blocks with the same content-policy response
            // shape a genuine scanner block uses, rather than silently
            // forwarding the exact content an operator configured a human
            // gate for — a `warn!` log is not an access control.
            _ => {
                telemetry.record(initial_mode, "blocked", "blocked").await;
                return jsonrpc_error_response(
                    StatusCode::BAD_REQUEST,
                    &request_id,
                    rpc_id,
                    -32001,
                    &format!(
                        "Request requires approval under policy '{policy}' but no task \
                         is available to park against"
                    ),
                    Some(json!({
                        "type": "content_policy_violation",
                        "policy": policy,
                        "scanners": scanners,
                        "reason": reason,
                    })),
                    Some("blocked"),
                );
            }
        }
    }

    // Task 17 (spec §5.7): the live path claims the task's lease for this
    // brokered call, now that quota/guard/approval admission have all
    // already succeeded and an upstream call is actually about to happen —
    // `dispatch.rs`'s own `dispatch_approved` claims at the exact analogous
    // point, right before its own hand-off. Held as a local for the rest of
    // the unary path below (releases via `Drop` on *every* return path once
    // acquired: a clean reply, an upstream error, the cancel-timeout
    // synthesis, a body-too-large rejection — never only the happy path),
    // or moved into `A2aStreamFinalizer` a little further down for the
    // streaming path, which ties its lifetime to the stream rather than
    // this handler (the same precedent `A2aStreamFinalizer` already
    // establishes for `quota_lease`).
    //
    // Ruling G: a `LeaseConflict` here — overwhelmingly the dispatcher
    // already mid-`dispatch_approved` on this same task, conceivably
    // another live replica — is advisory, not authoritative. The lease's
    // purpose (spec §5.7) is making a claim traceable to a replica and
    // reclaimable by the reaper, not mutual exclusion of legitimate
    // clients: failing a real client's call because a 30s background lease
    // is held would be a self-inflicted outage strictly worse than the
    // contention it prevents. So this logs, counts, and still forwards the
    // request — never returns an error of its own.
    let mut live_lease: Option<LeaseGuard> = None;
    if wants_live_lease {
        if let (Some(task), Some(broker)) = (telemetry.task(), state.gateway.task_broker.as_ref()) {
            let limits = broker.limits();
            // Important 6 (Task 17 fix round 1): a process-wide owner id,
            // not minted per request — see `live_owner_id`'s own docs for
            // why.
            let owner = live_owner_id();
            match LeaseGuard::acquire(
                broker.store_handle(),
                &task.synapse_id,
                owner,
                limits.lease_ttl,
                limits.heartbeat_interval,
            )
            .await
            {
                Ok(guard) => live_lease = Some(guard),
                Err(TaskStoreError::LeaseConflict { held_by }) => {
                    state.gateway.metrics.task_lease_contention();
                    tracing::warn!(
                        target: "synapse::tasks",
                        task_id = %task.synapse_id,
                        held_by = ?held_by,
                        "live path: task lease held by another claimant; brokering without it"
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        target: "synapse::tasks",
                        task_id = %task.synapse_id,
                        error = %e,
                        "live path: failed to claim task lease; brokering without it"
                    );
                }
            }
        }
    }

    let outbound_bytes = match serde_json::to_vec(&Value::Object(obj)) {
        Ok(b) => b,
        Err(_) => {
            telemetry.finish_span("error");
            return jsonrpc_error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &request_id,
                rpc_id,
                -32603,
                "Internal serialization error",
                None,
                None,
            );
        }
    };

    let upstream_url = match reqwest::Url::parse(&agent.endpoint_url) {
        Ok(u)
            if matches!(u.scheme(), "http" | "https")
                && u.host_str().is_some_and(|h| !h.is_empty()) =>
        {
            u
        }
        _ => {
            telemetry
                .record(initial_mode, "upstream_error", "error")
                .await;
            return jsonrpc_error_response(
                StatusCode::BAD_GATEWAY,
                &request_id,
                rpc_id,
                -32003,
                "Invalid upstream agent endpoint URL",
                None,
                None,
            );
        }
    };

    let client = match if wants_stream {
        &state.stream_client
    } else {
        &state.unary_client
    } {
        Ok(c) => c,
        Err(err) => {
            tracing::error!(
                target: "synapse::a2a",
                error = %err,
                "HTTP client initialization failed"
            );
            telemetry
                .record(initial_mode, "upstream_error", "error")
                .await;
            return jsonrpc_error_response(
                StatusCode::BAD_GATEWAY,
                &request_id,
                rpc_id,
                -32003,
                "Upstream HTTP client unavailable",
                None,
                None,
            );
        }
    };

    let mut outbound_headers = reqwest::header::HeaderMap::new();
    outbound_headers.remove(crate::trace_ctx::TRACEPARENT_HEADER);
    outbound_headers.remove(crate::trace_ctx::TRACESTATE_HEADER);
    a2a_scope
        .trace_context()
        .inject_into_headers(&mut outbound_headers);

    let mut req_builder = client
        .post(upstream_url)
        .headers(outbound_headers)
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    req_builder = insert_verified_header(req_builder, "x-request-id", &request_id);
    req_builder = insert_verified_header(req_builder, "x-synapse-tenant", &tenant);

    for accept_val in headers.get_all(header::ACCEPT) {
        if let Ok(hv) = reqwest::header::HeaderValue::from_bytes(accept_val.as_bytes()) {
            req_builder = req_builder.header(reqwest::header::ACCEPT, hv);
        }
    }
    if let Some(ws) = ctx.workspace.as_deref().filter(|s| !s.is_empty()) {
        req_builder = insert_verified_header(req_builder, "x-synapse-workspace", ws);
    }
    if let Some(user) = ctx.user.as_deref().filter(|s| !s.is_empty()) {
        req_builder = insert_verified_header(req_builder, "x-synapse-user", user);
    }
    if let Some(agent_id) = ctx.agent_id.as_deref().filter(|s| !s.is_empty()) {
        req_builder = insert_verified_header(req_builder, "x-synapse-agent-id", agent_id);
    }

    let resp = match req_builder.body(outbound_bytes).send().await {
        Ok(r) => r,
        Err(err) => {
            // spec §5.13: `tasks/cancel` times out without an upstream answer.
            // Synapse still gives the client a definitive `Canceled` reply —
            // it must not leave a cancel hanging, nor silently claim an
            // upstream confirmation that never happened — recording the
            // uncertainty in *both* `metadata.upstream_cancel_unconfirmed`
            // on the response *and* `degraded` on the durable record
            // (`mark_degraded` is exactly the §5.13 diagnostic-metadata
            // channel, never refused on a terminal task): a `tasks/get` or
            // an operator inspecting the store must not see an ordinary
            // confirmed cancellation while the agent may still be running
            // and billing. The ledger row below still records this call,
            // and nothing here stops a *later* frame for this same task
            // from recording its own: the task state machine never gates
            // the ledger. `telemetry.task()` is `Some` here only for a task
            // Synapse actually brokered (`resolve_existing_task_context`
            // returns `None` for an unknown id), so an id Synapse never
            // brokered falls straight through to the ordinary upstream-
            // unreachable reply below instead of fabricating this answer.
            if let Some(task) = telemetry.task() {
                if task.is_cancel && err.is_timeout() {
                    apply_broker_event_and_record_metrics(
                        &state.gateway,
                        &agent.id,
                        &task.synapse_id,
                        UpstreamEvent::Frame(TaskState::Canceled),
                    )
                    .await;
                    if let Some(broker) = state.gateway.task_broker.as_ref() {
                        let _ = broker.mark_degraded(&task.synapse_id).await;
                    }
                    telemetry.record(initial_mode, "ok", "ok").await;
                    return synthesized_unconfirmed_cancel_response(
                        &request_id,
                        rpc_id,
                        &task.synapse_id,
                    );
                }
            }
            tracing::warn!(
                target: "synapse::a2a",
                agent = %id,
                method = %method,
                error = %err,
                "upstream A2A request failed"
            );
            // Finding 5: this and every other terminating "error" outcome
            // applies `UpstreamEvent::UpstreamUnavailable` generically via
            // `A2aTelemetryCtx::record` below, rather than repeating the
            // apply-and-record-metrics block at every call site.
            telemetry
                .record(initial_mode, "upstream_error", "error")
                .await;
            return jsonrpc_error_response(
                StatusCode::BAD_GATEWAY,
                &request_id,
                rpc_id,
                -32003,
                "Upstream agent unreachable",
                None,
                None,
            );
        }
    };

    let status = resp.status();
    let content_type_raw = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();
    let media_type = content_type_raw
        .split(';')
        .next()
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_default();

    if status.is_success() && media_type == "text/event-stream" {
        let has_output = snap.guard.has_output(policy);
        let has_output_model_armor = snap.guard.has_output_model_armor(policy);
        let span_for_stream = telemetry.take_span();
        // Task 10: a stream tied to a task (every `STREAM_OPENING_METHODS`
        // call, resolved/created above) gets an `EventLog` so
        // `A2aSseStream` can persist each forwarded frame before the
        // client observes it. No task (e.g. `TasksMode::Disabled`, or a
        // method with no task semantics) means no log — frames forward
        // exactly as before Task 10 ever existed.
        let task_ctx_for_stream = telemetry.task();
        let task_id_for_stream = task_ctx_for_stream
            .as_ref()
            .map(|task| task.synapse_id.clone());
        // Task 12 gap 2 (spec §5.6): seeds `A2aSseStream`'s own id
        // translation with whatever upstream id a prior call on this same
        // task already learned — mirroring `apply_task_mirroring`'s own
        // `task.upstream_id.clone().or_else(...)` preference for the
        // already-resolved id over learning it fresh. `None` here simply
        // means this stream itself is the one that will learn it, from
        // whichever frame first carries one.
        let upstream_task_id_for_stream = task_ctx_for_stream.and_then(|task| task.upstream_id);
        let event_log_for_stream = task_id_for_stream.as_ref().and_then(|_| {
            state.gateway.task_broker.as_ref().map(|broker| {
                Arc::new(EventLog::new(broker.clone(), state.gateway.metrics.clone()))
            })
        });
        let finalizer = A2aStreamFinalizer {
            gateway: state.gateway.clone(),
            snap: snap.clone(),
            ctx,
            tenant,
            agent_id: id,
            route,
            method,
            request_id: request_id.clone(),
            policy: policy.to_string(),
            has_output,
            has_output_model_armor,
            started,
            agg_outcome: "pass",
            total_scan_secs: 0.0,
            matched_scanners: Vec::new(),
            saw_rpc_error: false,
            quota_lease: Some(quota_lease),
            span: span_for_stream,
            trace_scope: Some(a2a_scope),
            finalized: false,
            task_id: task_id_for_stream.clone(),
            live_lease,
        };
        let sse_stream = A2aSseStream::new(
            resp.bytes_stream(),
            rpc_id,
            finalizer,
            event_log_for_stream,
            task_id_for_stream,
            upstream_task_id_for_stream,
        );
        let mut http_resp = (StatusCode::OK, Body::from_stream(sse_stream)).into_response();
        http_resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        http_resp
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        if let Ok(hv) = HeaderValue::from_str(&request_id) {
            http_resp.headers_mut().insert("x-request-id", hv);
        }
        if input_masked {
            http_resp
                .headers_mut()
                .insert("x-synapse-guard", HeaderValue::from_static("masked"));
        }
        return http_resp;
    }

    let http_resp = crate::trace_ctx::with_trace_scope(
        a2a_scope,
        handle_unary_response(
            &telemetry,
            resp,
            status,
            &content_type_raw,
            policy,
            rpc_id,
            input_masked,
        ),
    )
    .await;
    if status.is_success() {
        quota_lease.record_usage(0, 0.0);
    }
    http_resp
}

async fn handle_unary_response(
    telemetry: &A2aTelemetryCtx<'_>,
    mut resp: reqwest::Response,
    status: reqwest::StatusCode,
    content_type_raw: &str,
    policy: &str,
    rpc_id: Value,
    input_masked: bool,
) -> Response {
    let mut buf = Vec::new();
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                if buf.len().saturating_add(chunk.len()) > MAX_BODY_BYTES {
                    telemetry.record("unary", "upstream_error", "error").await;
                    return jsonrpc_error_response(
                        StatusCode::BAD_GATEWAY,
                        telemetry.request_id,
                        rpc_id,
                        -32003,
                        "Upstream response exceeds 16 MiB limit",
                        None,
                        None,
                    );
                }
                buf.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(err) => {
                tracing::warn!(
                    target: "synapse::a2a",
                    agent = %telemetry.agent_id,
                    method = %telemetry.method,
                    error = %err,
                    "reading upstream A2A unary response failed"
                );
                telemetry.record("unary", "upstream_error", "error").await;
                return jsonrpc_error_response(
                    StatusCode::BAD_GATEWAY,
                    telemetry.request_id,
                    rpc_id,
                    -32003,
                    "Upstream agent unreachable",
                    None,
                    None,
                );
            }
        }
    }

    let mut output_masked = false;
    let mut final_bytes = buf;
    let (outcome, ledger_status) = if status.is_success() {
        match serde_json::from_slice::<Value>(&final_bytes) {
            Ok(Value::Object(mut resp_obj)) => {
                let has_rpc_error = resp_obj.get("error").is_some_and(|e| !e.is_null());

                // Mirror-mode task bookkeeping (spec §5.2/§5.6): runs on
                // every successful `result` regardless of whether this
                // policy has an output scanner configured — unlike the
                // guard-scan block below, it has no dependency on
                // `has_output`. Passes `result` (never the whole frame,
                // whose top-level `id` is the JSON-RPC call id, not a task
                // id) to the rewrite pass, per the two caller contracts in
                // `tasks::rewrite`'s module docs.
                let mut task_rewrote = false;
                if !has_rpc_error {
                    if let Some(task) = telemetry.task() {
                        if let Some(result_mut) = resp_obj.get_mut("result") {
                            task_rewrote = apply_task_mirroring(
                                telemetry.gateway,
                                telemetry.agent_id,
                                &task,
                                result_mut,
                            )
                            .await;
                        }
                    }
                }

                if telemetry.snap.guard.has_output(policy) {
                    if let Some(result_mut) = resp_obj.get_mut("result") {
                        let scan_started = Instant::now();
                        let scan = match telemetry
                            .snap
                            .guard
                            .screen_output_segments_async(
                                policy,
                                GuardLane::A2a,
                                a2a_result_leaves(result_mut),
                            )
                            .await
                        {
                            Ok(scan) => scan,
                            Err(GatewayError::GuardUnavailable { policy }) => {
                                telemetry.snap.guard.record_lane_output_scan(
                                    &policy,
                                    GuardLane::A2a,
                                    "model_armor_error",
                                    scan_started.elapsed().as_secs_f64(),
                                    &[],
                                );
                                telemetry.record("unary", "blocked", "error").await;
                                return jsonrpc_error_response(
                                    StatusCode::SERVICE_UNAVAILABLE,
                                    telemetry.request_id,
                                    rpc_id,
                                    -32002,
                                    &format!("Guardrail policy '{policy}' unavailable"),
                                    None,
                                    None,
                                );
                            }
                            Err(_) => {
                                telemetry.record("unary", "blocked", "error").await;
                                return jsonrpc_error_response(
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    telemetry.request_id,
                                    rpc_id,
                                    -32603,
                                    "Internal guardrail error",
                                    None,
                                    None,
                                );
                            }
                        };
                        telemetry.snap.guard.record_lane_output_scan(
                            policy,
                            GuardLane::A2a,
                            scan.outcome,
                            scan_started.elapsed().as_secs_f64(),
                            &scan.matched,
                        );
                        if !scan.blockers.is_empty() {
                            telemetry.record("unary", "blocked", "blocked").await;
                            return jsonrpc_error_response(
                                StatusCode::OK,
                                telemetry.request_id,
                                rpc_id,
                                -32001,
                                &format!("Response blocked by content policy '{policy}'"),
                                Some(json!({
                                    "type": "content_policy_violation",
                                    "policy": policy,
                                    "scanners": scan.blockers,
                                })),
                                Some("blocked"),
                            );
                        }
                        if scan.masked || scan.outcome == "masked" {
                            output_masked = true;
                        }
                    }
                }
                if output_masked || task_rewrote {
                    if let Ok(serialized) = serde_json::to_vec(&Value::Object(resp_obj)) {
                        final_bytes = serialized;
                    }
                }
                if has_rpc_error {
                    ("rpc_error", "error")
                } else {
                    ("ok", "ok")
                }
            }
            _ => ("ok", "ok"),
        }
    } else {
        ("upstream_error", "error")
    };

    telemetry.record("unary", outcome, ledger_status).await;

    let axum_status = StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut http_resp = (axum_status, Bytes::from(final_bytes)).into_response();
    let ct_hv = HeaderValue::from_str(content_type_raw)
        .unwrap_or_else(|_| HeaderValue::from_static("application/json"));
    http_resp.headers_mut().insert(header::CONTENT_TYPE, ct_hv);
    if let Ok(hv) = HeaderValue::from_str(telemetry.request_id) {
        http_resp.headers_mut().insert("x-request-id", hv);
    }
    if input_masked || output_masked {
        http_resp
            .headers_mut()
            .insert("x-synapse-guard", HeaderValue::from_static("masked"));
    }
    http_resp
}

struct ValidatedJsonRpc {
    obj: Map<String, Value>,
    method: String,
    rpc_id: Value,
}

struct JsonRpcInvalid {
    rpc_id: Value,
    message: &'static str,
}

fn validate_jsonrpc_request(parsed: Value) -> Result<ValidatedJsonRpc, JsonRpcInvalid> {
    let Value::Object(obj) = parsed else {
        return Err(JsonRpcInvalid {
            rpc_id: Value::Null,
            message: "Invalid Request: expected single JSON-RPC 2.0 request object",
        });
    };

    let rpc_id = match obj.get("id") {
        None => Value::Null,
        Some(v @ (Value::String(_) | Value::Number(_) | Value::Null)) => v.clone(),
        Some(Value::Bool(_) | Value::Array(_) | Value::Object(_)) => {
            return Err(JsonRpcInvalid {
                rpc_id: Value::Null,
                message: "Invalid Request: 'id' must be a string, number, or null",
            });
        }
    };

    if obj
        .keys()
        .any(|k| !matches!(k.as_str(), "jsonrpc" | "method" | "params" | "id"))
    {
        return Err(JsonRpcInvalid {
            rpc_id,
            message: "Invalid Request: unexpected top-level member",
        });
    }

    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Err(JsonRpcInvalid {
            rpc_id,
            message: "Invalid Request: 'jsonrpc' must equal '2.0'",
        });
    }

    let method = match obj.get("method").and_then(Value::as_str) {
        Some(m)
            if !m.is_empty() && m.len() <= MAX_METHOD_LEN && !m.chars().any(char::is_control) =>
        {
            m.to_string()
        }
        _ => {
            return Err(JsonRpcInvalid {
                rpc_id,
                message: "Invalid Request: 'method' must be a non-empty string",
            });
        }
    };

    if let Some(params) = obj.get("params") {
        if !matches!(params, Value::Object(_) | Value::Array(_) | Value::Null) {
            return Err(JsonRpcInvalid {
                rpc_id,
                message: "Invalid Request: 'params' must be an object, array, or null",
            });
        }
    }

    Ok(ValidatedJsonRpc {
        obj,
        method,
        rpc_id,
    })
}

fn jsonrpc_error_response(
    status: StatusCode,
    request_id: &str,
    rpc_id: Value,
    code: i64,
    message: &str,
    data: Option<Value>,
    guard_header: Option<&'static str>,
) -> Response {
    let mut err_obj = json!({
        "code": code,
        "message": message,
    });
    if let Some(d) = data {
        err_obj["data"] = d;
    }
    let payload = json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "error": err_obj,
    });
    let bytes = serde_json::to_vec(&payload).unwrap_or_else(|_| {
        br#"{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"Internal error"}}"#
            .to_vec()
    });

    let mut resp = (status, Bytes::from(bytes)).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    if let Ok(hv) = HeaderValue::from_str(request_id) {
        resp.headers_mut().insert("x-request-id", hv);
    }
    if let Some(guard_val) = guard_header {
        resp.headers_mut()
            .insert("x-synapse-guard", HeaderValue::from_static(guard_val));
    }
    resp
}

/// Builds a successful JSON-RPC response from a locally-computed `result` —
/// the counterpart to [`jsonrpc_error_response`] for calls this gateway
/// answers itself and never forwards upstream (today: `tasks/
/// pushNotificationConfig/*`, Task 8). Same header/status shape as
/// [`synthesized_unconfirmed_cancel_response`], generalized to any result
/// value instead of one hardcoded payload.
fn jsonrpc_success_response(request_id: &str, rpc_id: Value, result: Value) -> Response {
    let payload = json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "result": result,
    });
    let bytes = serde_json::to_vec(&payload).unwrap_or_else(|_| {
        br#"{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"Internal error"}}"#
            .to_vec()
    });

    let mut resp = (StatusCode::OK, Bytes::from(bytes)).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    if let Ok(hv) = HeaderValue::from_str(request_id) {
        resp.headers_mut().insert("x-request-id", hv);
    }
    resp
}

fn insert_verified_header(
    builder: reqwest::RequestBuilder,
    name: &'static str,
    value: &str,
) -> reqwest::RequestBuilder {
    match reqwest::header::HeaderValue::from_str(value) {
        Ok(hv) => builder.header(name, hv),
        Err(_) => builder,
    }
}

/// Per-request A2A task-mirroring context (spec §5.2/§5.6), resolved once by
/// [`resolve_task_context`] right after the agent is known and before quota
/// or guard admission, whenever `gateway.task_broker` is `Some` and `method`
/// carries task semantics (`message/send`, `tasks/get`, `tasks/cancel`).
#[derive(Debug, Clone)]
struct TaskCallCtx {
    /// The Synapse-minted id: freshly created for a new `message/send`, or
    /// the id the client sent us (and that we resolved an upstream mapping
    /// — possibly `None` — for) otherwise.
    synapse_id: String,
    /// The upstream agent's own id for this task, looked up *before* this
    /// call. `None` on first contact (nothing learned yet) or when
    /// `synapse_id` is one Synapse never brokered.
    upstream_id: Option<String>,
    /// Whether a successful response should drive the state machine
    /// (`message/send`, `tasks/cancel`) rather than only translate ids
    /// (`tasks/get`, spec §5.6: forwarded and id-translated, never answered
    /// locally, never mutates state).
    apply_on_response: bool,
    /// `tasks/cancel` specifically — the unary-timeout special case (spec
    /// §5.13: an unconfirmed cancel still marks the task `Canceled`, with
    /// the uncertainty recorded, rather than left hanging or failed).
    is_cancel: bool,
}

/// The task id a client sent us, at any of the shapes
/// [`crate::tasks::rewrite`] accepts inbound: `params.message.{taskId,
/// task_id}` (answering a Question), or `params.{taskId,task_id,id}`
/// (`tasks/get` / `tasks/cancel`, A2A v1.0 and v0.3). Reads
/// `rewrite::INBOUND_MESSAGE_TASK_ID_KEYS` / `INBOUND_TOP_LEVEL_TASK_ID_KEYS`
/// directly, rather than duplicating the key lists, so the id this function
/// finds can never drift from the one [`rewrite_inbound`] goes on to
/// translate — a desync there would mean caller contract B (the exact
/// `synapse_id` resolved the upstream id from) fails silently.
fn extract_request_task_id(params: &Value) -> Option<String> {
    use crate::tasks::rewrite::{INBOUND_MESSAGE_TASK_ID_KEYS, INBOUND_TOP_LEVEL_TASK_ID_KEYS};

    let obj = params.as_object()?;
    obj.get("message")
        .and_then(Value::as_object)
        .and_then(|m| INBOUND_MESSAGE_TASK_ID_KEYS.iter().find_map(|k| m.get(*k)))
        .and_then(Value::as_str)
        .or_else(|| {
            INBOUND_TOP_LEVEL_TASK_ID_KEYS
                .iter()
                .find_map(|k| obj.get(*k))
                .and_then(Value::as_str)
        })
        .map(str::to_string)
}

/// Resolves (or mints) this call's [`TaskCallCtx`] and rewrites `params` in
/// place from the Synapse id to the upstream id the agent recognizes (spec
/// Outcome of [`resolve_existing_task_context`] — a three-way result,
/// deliberately not `Option<TaskCallCtx>`, because its two "nothing found"
/// cases must be told apart by the caller:
///
/// - [`Self::NoIdPresent`]: `params` carried no task id at all (a fresh
///   `message/send` turn, or a malformed `tasks/get` / `tasks/cancel`).
///   The only one of the three where a `message/send` creation fallback
///   may run.
/// - [`Self::UnknownId`]: `params` carried a task id, but `broker.get`
///   found no record for it — stale, evicted, TTL'd, or an id Synapse
///   never brokered in the first place (an agent-minted id). Synapse must
///   not claim authority over a task it never brokered, and must
///   certainly not substitute a *different* one: collapsing this into
///   `NoIdPresent` was exactly the regression this type exists to
///   prevent — it minted an unrelated task and returned its id to a
///   client that sent a specific one. `params` is left byte-for-byte
///   untouched (no rewrite), so the original id passes straight through
///   to the upstream agent, which may well recognize it even though
///   Synapse's own store does not.
/// - [`Self::Found`]: a task Synapse already brokered.
enum ExistingTaskLookup {
    NoIdPresent,
    UnknownId,
    Found(TaskCallCtx),
}

/// Resolves this call's [`TaskCallCtx`] against a task Synapse already
/// brokered — never creates one. Called before quota/guard admission so a
/// deny/block event has an *existing* record to apply to (a continuation
/// turn), while leaving a brand-new `message/send` (spec §5.6:
/// [`ExistingTaskLookup::NoIdPresent`] only) to be created after admission
/// succeeds (see [`create_task_after_admission`]) — a cheap
/// denial-of-service otherwise: hammering a blocked policy or exhausted
/// quota would durably INSERT into `a2a_tasks` on every rejected call, and
/// nothing in `TaskLimits`/`TaskBroker::create` caps that table's size.
///
/// A task-store error on the `get` is treated the same as `UnknownId`:
/// Mirror-mode bookkeeping must never be the reason a real A2A call fails,
/// and "the store errored" is no more grounds to mint a substitute task
/// than "the store said no" is.
///
/// Review round 1, Finding 7: a record found by id alone, with no check
/// that it belongs to `tenant`/`agent_id`, would let any authenticated
/// caller who merely *knows* a task id read (`tasks/get`) or drive
/// (`tasks/cancel`, a `message/send` continuation) a task that isn't
/// theirs — the lookup must be scoped to both before anything built on
/// top of it (translation, `-32602`/`-32001` shaping) ever runs. A
/// tenant/agent mismatch is reported exactly like `UnknownId`, never a
/// distinct outcome: the client must not be able to tell "wrong tenant"
/// apart from "no such task" by its response shape.
async fn resolve_existing_task_context(
    broker: &TaskBroker,
    method: &str,
    tenant: &str,
    agent_id: &str,
    params: &mut Value,
) -> ExistingTaskLookup {
    let (synapse_id, apply_on_response, is_cancel) = match method {
        "tasks/get" => (extract_request_task_id(params), false, false),
        "tasks/cancel" => (extract_request_task_id(params), true, true),
        // Task 11 (spec §5.14): reached only when `tasks/resubscribe` falls
        // through to this ordinary forwarding path — `TasksMode::Broker`
        // never does (it is served entirely from the event log, before
        // this function ever runs; see `handle_broker_resubscribe`).
        // `Mirror` keeps no promise of resumability and must forward
        // upstream, resolved and id-translated exactly like `tasks/get`:
        // never answered locally, never mutates state (`apply_on_response:
        // false`) — a locally-served answer carrying state but no history
        // is the "resumability that silently isn't" anti-goal this mode
        // must not fall into.
        "tasks/resubscribe" => (extract_request_task_id(params), false, false),
        // A stream-opening call (`message/stream` and its
        // `STREAM_OPENING_METHODS` aliases) is resolved exactly like
        // `message/send`: Task 10 needs every opened stream tied to a task
        // id so `EventLog::append_then_forward` has somewhere to append
        // frames. `tasks/resubscribe` is excluded from
        // `STREAM_OPENING_METHODS` by construction — it resumes a stream
        // already tied to an existing task id rather than opening one.
        "message/send" => (extract_request_task_id(params), true, false),
        m if STREAM_OPENING_METHODS.contains(&m) => (extract_request_task_id(params), true, false),
        _ => (None, false, false),
    };
    let Some(synapse_id) = synapse_id else {
        return ExistingTaskLookup::NoIdPresent;
    };

    let Some(record) = broker
        .get(&synapse_id)
        .await
        .ok()
        .flatten()
        .filter(|record| record.tenant == tenant && record.agent_id == agent_id)
    else {
        return ExistingTaskLookup::UnknownId;
    };
    let task = TaskCallCtx {
        synapse_id,
        upstream_id: record.upstream_task_id,
        apply_on_response,
        is_cancel,
    };
    rewrite_inbound(params, &task.synapse_id, task.upstream_id.as_deref());
    ExistingTaskLookup::Found(task)
}

/// `tasks/resubscribe`'s `Broker`-mode call site (spec §5.14) — see the
/// call site's own comment for why this runs before quota/guard/ledger.
/// Looks up `task_id` from `params` the same way `tasks/get` does
/// (`extract_request_task_id`, A2A v1.0's `params.taskId` or v0.3's
/// `params.id`), and a missing or unknown id is reported exactly like
/// `tasks/get`'s own `-32602`/`-32001` — a replay is still a lookup, and an
/// id Synapse never brokered is no more "found" here than it is there.
/// `rpc_id`/`request_id` are used only for that error shape; the streamed
/// SSE frames themselves carry no JSON-RPC `id` at all (see
/// `EventLog::replay_then_tail`'s own docs on why it is never handed one).
#[allow(clippy::too_many_arguments)]
async fn handle_broker_resubscribe(
    gateway: &Gateway,
    broker: &Arc<TaskBroker>,
    agent_id: &str,
    tenant: &str,
    request_id: &str,
    rpc_id: Value,
    params: &Value,
    telemetry: &A2aTelemetryCtx<'_>,
    started: Instant,
) -> Response {
    let Some(task_id) = extract_request_task_id(params) else {
        telemetry.finish_span("error");
        return jsonrpc_error_response(
            StatusCode::BAD_REQUEST,
            request_id,
            rpc_id,
            -32602,
            "tasks/resubscribe requires a task id",
            None,
            None,
        );
    };

    // Review round 1, Finding 7: scoped to `tenant`/`agent_id`, not looked
    // up by id alone — otherwise any authenticated caller who knows a task
    // id could replay another tenant's entire frame history (full message
    // and artifact content), a strictly worse disclosure than `tasks/get`'s
    // own single state field. A mismatch reports the same not-found shape
    // as a genuinely unknown id, never a distinct error — the response
    // must not confirm that someone else's task exists.
    let scoped = broker
        .get(&task_id)
        .await
        .ok()
        .flatten()
        .filter(|record| record.tenant == tenant && record.agent_id == agent_id);
    if scoped.is_none() {
        telemetry.finish_span("not_found");
        return jsonrpc_error_response(
            StatusCode::NOT_FOUND,
            request_id,
            rpc_id,
            -32001,
            &format!("Task '{task_id}' not found"),
            None,
            None,
        );
    }

    let after_seq = extract_after_seq(params);
    let event_log = Arc::new(EventLog::new(broker.clone(), gateway.metrics.clone()));
    let stream = event_log.replay_then_tail(&task_id, after_seq);

    telemetry.finish_span("ok");
    gateway.metrics.a2a_request(
        agent_id,
        "tasks/resubscribe",
        "stream",
        "ok",
        started.elapsed().as_secs_f64(),
    );

    let mut resp = (StatusCode::OK, Body::from_stream(stream)).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    if let Ok(hv) = HeaderValue::from_str(request_id) {
        resp.headers_mut().insert("x-request-id", hv);
    }
    resp
}

/// The resumption cursor `tasks/resubscribe` carries — a Synapse extension,
/// not part of standard A2A, so there is no existing key name to match;
/// accepts both `afterSeq` (A2A's own camelCase convention) and `after_seq`
/// (snake_case), the same dual-spelling tolerance `rewrite.rs`'s wrapper
/// keys use elsewhere in this crate. Missing or non-numeric defaults to
/// `0` — replay the task's entire history.
fn extract_after_seq(params: &Value) -> u64 {
    params
        .as_object()
        .and_then(|obj| obj.get("afterSeq").or_else(|| obj.get("after_seq")))
        .and_then(Value::as_u64)
        .unwrap_or(0)
}

/// Mints a brand-new task for a `message/send` that carried no id Synapse
/// already knew about — called only *after* quota and guard admission both
/// succeed (spec §5.3's brief-pinned ordering), so a request that never
/// gets brokered (blocked, rate-limited) leaves no record at all. A brand
/// new task never needs an inbound id rewrite: by construction there is no
/// existing id in `params` for [`resolve_existing_task_context`] to have
/// found, which is the only reason this call is happening at all.
async fn create_task_after_admission(
    broker: &TaskBroker,
    agent_id: &str,
    tenant: &str,
) -> Option<TaskCallCtx> {
    match broker
        .create(NewTask {
            agent_id: agent_id.to_string(),
            tenant: tenant.to_string(),
            workspace: None,
            user: None,
            context_id: None,
        })
        .await
    {
        Ok(record) => Some(TaskCallCtx {
            synapse_id: record.task_id,
            upstream_id: None,
            apply_on_response: true,
            is_cancel: false,
        }),
        Err(e) => {
            tracing::warn!(
                target: "synapse::tasks",
                error = %e,
                "failed to create A2A task record; proceeding without task mirroring"
            );
            None
        }
    }
}

/// Applies `event` to `synapse_id`'s state machine and records
/// `synapse_a2a_tasks_total` / `synapse_a2a_tasks_active` /
/// `synapse_a2a_task_duration_seconds` / `synapse_a2a_task_late_frames_total`
/// — the metrics Task 5's `TaskBroker::late_frame_count()` was "deliberately
/// left for you to wire into `GatewayMetrics`" for.
///
/// A late frame (the task was already terminal) bumps only the late-frame
/// counter: it is not a real transition, so it must not double-count
/// `tasks_total` or double-decrement `tasks_active` for a task already
/// accounted for. Distinguished by `apply`'s own per-call
/// `ApplyOutcome::late_frame` (fix round 1, Important 5) — never by a diff
/// of `TaskBroker::late_frame_count()`, which is one counter shared by
/// every task this broker handles and would read as a false positive
/// whenever some *other* task's late frame landed in the same window — nor
/// by the late-frame check alone: an `Unparseable` frame is absorbed by a
/// different counter and would otherwise be mistaken for a genuine
/// transition, so the before/after state comparison below still guards
/// that case.
async fn apply_broker_event_and_record_metrics(
    gateway: &Gateway,
    agent_id: &str,
    synapse_id: &str,
    event: UpstreamEvent,
) {
    let Some(broker) = gateway.task_broker.as_ref() else {
        return;
    };
    let before_state = broker.get(synapse_id).await.ok().flatten().map(|r| r.state);
    let Ok(outcome) = broker.apply(synapse_id, event).await else {
        return;
    };
    if outcome.approval_abandoned {
        gateway.metrics.task_approval_abandoned();
    }
    if outcome.late_frame {
        gateway.metrics.task_late_frame();
        return;
    }
    let updated = outcome.record;
    if before_state == Some(updated.state) {
        return;
    }
    let state_label = crate::tasks::state_to_str(updated.state);
    gateway.metrics.task_transition(agent_id, state_label);
    if updated.state.is_terminal() {
        gateway.metrics.task_active_dec(agent_id);
        let secs = chrono::Utc::now()
            .signed_duration_since(updated.created_at)
            .to_std()
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        gateway.metrics.task_duration(agent_id, state_label, secs);
    }
}

/// Fires one `Action::Notify` event (Task 13) for `task_id`: best-effort,
/// like `apply_broker_event_and_record_metrics` above — a failure to append
/// is logged and swallowed, never propagated, because a notify is
/// observational and must never affect what the caller sees for the
/// request it fired on. The one caller-side invariant this does *not*
/// enforce is "exactly once" — that is a property of where this is called
/// from (see the two call sites in the main handler), not of this
/// function, which simply fires what it is asked to fire.
async fn fire_notify_event(broker: &TaskBroker, task_id: &str, policy: &str, scanners: &[String]) {
    if let Err(e) = broker.notify(task_id, policy, scanners).await {
        tracing::warn!(
            task_id,
            policy,
            error = %e,
            "failed to record notify event"
        );
    }
}

/// Parks `body` for human approval instead of ever forwarding it upstream
/// (Task 14, spec §5.5). `reason` is `"guard_match"` (a configured
/// action-risk scanner's `action = "approve"` matched; `scanners` names the
/// matches) or `"agent_requires_approval"` (the agent's own
/// `SynapseA2aAgent.spec.requiresApproval`; `scanners` is empty — there is
/// no scanner to name).
///
/// The parked payload — `body` (the full inbound JSON-RPC object), the
/// resolved `RequestCtx`, and the stamped `x-synapse-*` identity this call
/// would otherwise have sent upstream (spec §5.5) — is capped at
/// `MAX_PARKED_BODY_BYTES` and refused outright, never truncated, when it
/// would exceed that. `TaskBroker::park` is atomic with the move to
/// `InputRequired` (store guarantee 5), so a client that gets `200`/one SSE
/// frame back from this function is guaranteed the park already happened
/// durably — never merely in this process's memory.
///
/// Resolution (the admin routes that record an approve/reject decision) is
/// Task 15 and resumption (replaying the parked body upstream) is Task 16;
/// this function only ever parks.
#[allow(clippy::too_many_arguments)]
async fn handle_approval_park(
    telemetry: &A2aTelemetryCtx<'_>,
    broker: &TaskBroker,
    task_id: &str,
    policy: &str,
    reason: &'static str,
    scanners: &[String],
    rpc_id: Value,
    body: Value,
    wants_stream: bool,
    initial_mode: &'static str,
) -> Response {
    let ctx = telemetry.ctx;
    let request_id = telemetry.request_id;
    let tenant = telemetry.tenant;
    let agent_id = telemetry.agent_id;

    let data = json!({
        "body": body,
        "ctx": {
            "tenant": ctx.tenant,
            "workspace": ctx.workspace,
            "user": ctx.user,
            "agent_id": ctx.agent_id,
            "scopes": ctx.scopes,
            "thread": ctx.thread,
            "message": ctx.message,
            "user_task_type": ctx.user_task_type,
            "ai_task_type": ctx.ai_task_type,
            "request_id": ctx.request_id,
        },
        // The `x-synapse-*` headers this call would have stamped on the
        // upstream request (see the real forwarding path's own
        // `insert_verified_header` calls below) — captured here so a later
        // resumption (Task 16) can replay the exact identity this request
        // carried, not whatever happens to be live when it resumes.
        "identity": {
            "x-request-id": request_id,
            "x-synapse-tenant": tenant,
            "x-synapse-workspace": ctx.workspace,
            "x-synapse-user": ctx.user,
            "x-synapse-agent-id": ctx.agent_id,
        },
        "agent_id": agent_id,
        "policy": policy,
        "reason": reason,
        "scanners": scanners,
        "created_at": chrono::Utc::now().to_rfc3339(),
    });

    let encoded_len = serde_json::to_vec(&data)
        .map(|b| b.len())
        .unwrap_or(usize::MAX);
    if encoded_len > MAX_PARKED_BODY_BYTES {
        telemetry
            .record(initial_mode, "bad_request", "bad_request")
            .await;
        return jsonrpc_error_response(
            StatusCode::BAD_REQUEST,
            request_id,
            rpc_id,
            -32001,
            "Request body too large to park for approval (max 1 MiB)",
            Some(json!({
                "type": "approval_payload_too_large",
                "max_bytes": MAX_PARKED_BODY_BYTES,
            })),
            None,
        );
    }

    let parked = ParkedRequest {
        request_id: request_id.to_string(),
        data,
    };
    if let Err(e) = broker.park(task_id, &parked).await {
        tracing::warn!(
            target: "synapse::tasks",
            task_id,
            error = %e,
            "failed to park request for approval"
        );
        telemetry
            .record(initial_mode, "bad_request", "park_failed")
            .await;
        return jsonrpc_error_response(
            StatusCode::BAD_REQUEST,
            request_id,
            rpc_id,
            -32001,
            "Task could not be parked for approval",
            None,
            None,
        );
    }
    telemetry
        .gateway
        .metrics
        .task_transition(agent_id, "input-required");
    telemetry.record(initial_mode, "parked", "parked").await;

    // Task 14 fix round, Important 5: persist the input-required frame to
    // the task's own event log in the same encoding `EventLog`/`tasks/
    // resubscribe` already expect (`FRAME_EVENT_TYPE`, `details.
    // frame_b64`) — `TaskBroker::park` itself appends no event, so without
    // this a client reconnecting through `tasks/resubscribe`, whether the
    // original call was unary or streaming, would replay an empty history
    // instead of the frame it was parked on. Best-effort: `park`'s own
    // atomicity (the state move plus the parked row) already committed
    // above; a failure here only degrades a later replay and must never
    // undo or fail the park itself.
    let frame = format_input_required_event(&rpc_id, task_id, policy, scanners);
    if let Err(e) = broker
        .append_event(
            task_id,
            &NewTaskEvent {
                timestamp: chrono::Utc::now(),
                event_type: FRAME_EVENT_TYPE.to_string(),
                details: json!({ "frame_b64": B64.encode(&frame) }),
            },
        )
        .await
    {
        tracing::warn!(
            target: "synapse::tasks",
            task_id,
            error = %e,
            "failed to persist the input-required frame for later replay"
        );
    }

    if wants_stream {
        let stream = futures::stream::once(async move { Ok::<Bytes, Infallible>(frame) });
        let mut resp = (StatusCode::OK, Body::from_stream(stream)).into_response();
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        resp.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        if let Ok(hv) = HeaderValue::from_str(request_id) {
            resp.headers_mut().insert("x-request-id", hv);
        }
        resp
    } else {
        let result = json!({
            "id": task_id,
            "kind": "task",
            "status": { "state": "input-required" },
            "artifacts": [{
                "artifactId": "approval-required",
                "name": "approval-required",
                "parts": [{
                    "kind": "data",
                    "data": { "policy": policy, "reason": reason, "scanners": scanners },
                }],
            }],
        });
        jsonrpc_success_response(request_id, rpc_id, result)
    }
}

/// Builds the single `TaskStatusUpdateEvent` SSE frame a parked streaming
/// call (`message/stream` / `tasks/sendSubscribe`) gets instead of ever
/// reaching upstream (Task 14, spec §5.5). Deliberately carries no `final`
/// key at all: the task is `input-required`, not terminal, so there is
/// nothing to set it to. The stream still closes right after this one
/// frame — there is nothing left to forward — but closing the transport and
/// marking the task finished are different things, and this frame must
/// never conflate them.
fn format_input_required_event(
    rpc_id: &Value,
    task_id: &str,
    policy: &str,
    scanners: &[String],
) -> Bytes {
    let payload = json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "result": {
            "kind": "status-update",
            "taskId": task_id,
            "status": { "state": "input-required" },
            "metadata": {
                "type": "approval_required",
                "policy": policy,
                "scanners": scanners,
            },
        },
    });
    Bytes::from(format!("data: {payload}\n\n"))
}

/// Runs Mirror-mode bookkeeping on a successful JSON-RPC `result` object:
/// learns the upstream task id on first contact, translates it back to the
/// Synapse id the client already holds (spec §5.6), and — only when
/// `task.apply_on_response` (never for `tasks/get`, which only translates
/// ids and is never answered locally) — derives and applies the resulting
/// `UpstreamEvent`.
///
/// `result` must be the `result` *value*, never the whole JSON-RPC frame:
/// the top-level frame's `id` is the JSON-RPC call id, not a task id, and
/// `result` is not one of `rewrite`'s wrapper keys, so passing the frame
/// would make both `rewrite_outbound` and `extract_upstream_task_id`
/// silently no-op.
///
/// Returns whether `result` was actually mutated, so the caller knows
/// whether the response body needs re-serializing.
async fn apply_task_mirroring(
    gateway: &Gateway,
    agent_id: &str,
    task: &TaskCallCtx,
    result: &mut Value,
) -> bool {
    let learned_upstream_id = extract_upstream_task_id(result);
    // Captured before `learned_upstream_id` is (possibly) moved into the
    // `set_upstream_task_id` call below: whether this response carried a
    // task id *anywhere* `rewrite`'s known locations look (`id` / `taskId` /
    // `task_id`, flat or one level wrapped) is exactly what distinguishes a
    // bare `Message` result from a `TaskArtifactUpdateEvent` — both derive
    // no `UpstreamEvent` from `derive_event_from_envelope`, but only the
    // former carries no task identity at all.
    let carried_no_task_id = learned_upstream_id.is_none();
    let effective_upstream_id = task
        .upstream_id
        .clone()
        .or_else(|| learned_upstream_id.clone());

    let rewrote = rewrite_outbound(result, &task.synapse_id, effective_upstream_id.as_deref());

    if task.upstream_id.is_none() {
        if let (Some(upstream_id), Some(broker)) =
            (learned_upstream_id, gateway.task_broker.as_ref())
        {
            let _ = broker
                .set_upstream_task_id(&task.synapse_id, &upstream_id)
                .await;
        }
    }

    if task.apply_on_response {
        match derive_event_from_envelope(result) {
            Some(event) => {
                apply_broker_event_and_record_metrics(gateway, agent_id, &task.synapse_id, event)
                    .await;
            }
            // A2A permits `message/send` to answer with a bare `Message`
            // instead of a `Task`, and the interaction genuinely completed —
            // it must not leave the record Synapse minted at creation
            // (spec §5.2: before any upstream call exists) stuck at
            // `Submitted` forever. Task 18's reaper cannot clean these up:
            // it only reclaims *leased* tasks whose lease expired, and an
            // unleased `Submitted` record is never touched, so an orphan
            // here would accumulate without bound and leak
            // `synapse_a2a_tasks_active` upward. Guarded on
            // `carried_no_task_id` so a legitimate `TaskArtifactUpdateEvent`
            // (which also derives no event, but carries the task's own
            // `taskId`) is never mistaken for completion.
            None if carried_no_task_id => {
                apply_broker_event_and_record_metrics(
                    gateway,
                    agent_id,
                    &task.synapse_id,
                    UpstreamEvent::Frame(TaskState::Completed),
                )
                .await;
            }
            None => {}
        }
    }

    rewrote
}

/// Synthesizes a successful `tasks/cancel` response for the unconfirmed-cancel
/// case (spec §5.13): the upstream agent never answered within the unary
/// timeout, so there is no upstream frame to translate ids from or derive
/// state from. Synapse still gives the client a definitive `Canceled`
/// answer — carrying its own id, never an upstream one the client has never
/// seen — while `metadata.upstream_cancel_unconfirmed` records that the
/// upstream agent itself never confirmed it.
fn synthesized_unconfirmed_cancel_response(
    request_id: &str,
    rpc_id: Value,
    synapse_id: &str,
) -> Response {
    let payload = json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "result": {
            "id": synapse_id,
            "kind": "task",
            "status": { "state": "canceled" },
            "metadata": { "upstream_cancel_unconfirmed": true },
        },
    });
    let bytes = serde_json::to_vec(&payload).unwrap_or_default();

    let mut resp = (StatusCode::OK, Bytes::from(bytes)).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    if let Ok(hv) = HeaderValue::from_str(request_id) {
        resp.headers_mut().insert("x-request-id", hv);
    }
    resp
}

struct A2aTelemetryCtx<'a> {
    gateway: &'a Gateway,
    snap: &'a GatewaySnapshot,
    ctx: &'a RequestCtx,
    tenant: &'a str,
    agent_id: &'a str,
    route: &'a str,
    method: &'a str,
    request_id: &'a str,
    started: Instant,
    span: parking_lot::Mutex<Option<crate::trace_ctx::ActiveSpan>>,
    /// Resolved once, right after the agent is known and before quota/guard
    /// admission (spec §5.3: a task must exist before a guard-block or
    /// quota-deny event can be applied to it) — `None` under
    /// `TasksMode::Disabled` or for a method with no task semantics.
    /// Interior mutability because `A2aTelemetryCtx` itself is constructed
    /// before the agent (and therefore the task) is resolved.
    task: parking_lot::Mutex<Option<TaskCallCtx>>,
}

impl A2aTelemetryCtx<'_> {
    fn take_span(&self) -> Option<crate::trace_ctx::ActiveSpan> {
        self.span.lock().take()
    }

    fn finish_span(&self, outcome: &'static str) {
        if let Some(mut span) = self.span.lock().take() {
            span.set_attribute(opentelemetry::KeyValue::new("synapse.outcome", outcome));
            if outcome == "ok" {
                span.finish_ok();
            } else {
                span.finish_err(outcome);
            }
        }
    }

    fn set_task(&self, task: TaskCallCtx) {
        *self.task.lock() = Some(task);
    }

    fn task(&self) -> Option<TaskCallCtx> {
        self.task.lock().clone()
    }

    /// Finishes this call's telemetry: span, `synapse_a2a_requests_total`,
    /// and the ledger row. Finding 5: `ledger_status == "error"` also
    /// applies `UpstreamEvent::UpstreamUnavailable` to any task this call
    /// resolved (gated on `apply_on_response`, same as the quota/guard
    /// branches above it) — folded in here, rather than repeated at every
    /// one of the half-dozen terminating-error call sites (an invalid
    /// endpoint URL, HTTP client init failure, a non-2xx upstream status, a
    /// JSON-RPC `error` body, an oversized response, a body-read failure),
    /// so a `Submitted`/`Working` task left behind by any of them is always
    /// moved to a terminal state instead of leaking `tasks_active` forever
    /// (Task 18's reaper only reclaims *leased* tasks whose lease expired;
    /// an unleased orphan is never touched).
    async fn record(&self, mode: &'static str, outcome: &'static str, ledger_status: &'static str) {
        self.finish_span(outcome);
        self.gateway.metrics.a2a_request(
            self.agent_id,
            self.method,
            mode,
            outcome,
            self.started.elapsed().as_secs_f64(),
        );
        let task = self.task();
        enqueue_a2a_usage(
            self.gateway,
            self.snap,
            self.ctx,
            self.tenant,
            self.agent_id,
            self.route,
            self.request_id,
            ledger_status,
            task.as_ref().map(|t| t.synapse_id.as_str()),
        );
        if ledger_status == "error" {
            if let Some(task) = task.filter(|t| t.apply_on_response) {
                apply_broker_event_and_record_metrics(
                    self.gateway,
                    self.agent_id,
                    &task.synapse_id,
                    UpstreamEvent::UpstreamUnavailable,
                )
                .await;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn enqueue_a2a_usage(
    gateway: &Gateway,
    snap: &GatewaySnapshot,
    ctx: &RequestCtx,
    tenant: &str,
    agent_id: &str,
    route: &str,
    request_id: &str,
    status: &'static str,
    task_id: Option<&str>,
) {
    let attr = Gateway::attribution_of_snap(snap, ctx, route);
    gateway.ledger.enqueue(UsageEntry {
        ts: chrono::Utc::now(),
        tenant: tenant.to_string(),
        workspace: attr.workspace,
        user: attr.user,
        agent_id: attr.agent_id,
        thread: attr.thread,
        message: attr.message,
        route: route.to_string(),
        provider: "a2a".into(),
        model: agent_id.to_string(),
        lane: "a2a".into(),
        input_tokens: 0,
        output_tokens: 0,
        cost_usd: 0.0,
        request_id: request_id.to_string(),
        status: status.into(),
        op: "a2a_call".into(),
        user_task_type: attr.user_task_type,
        ai_task_type: attr.ai_task_type,
        score: None,
        confidence: None,
        tier: None,
        outcome: None,
        task_id: task_id.map(str::to_string),
        approval_digest: None,
        approval_event_seq: None,
    });
}

/// Find the earliest SSE blank-line boundary (`\r\n\r\n` or `\n\n`) in `window`
/// starting at `search_from`, returning `(frame_end_index, delimiter_len)`.
///
/// Callers pass `search_from = prev_unconsumed_len.saturating_sub(3)` so
/// multi-chunk partial frames are scanned incrementally in `O(N)` total time.
/// `pub(crate)` (Task 18): `tasks::reaper`'s one-shot re-attach splits a
/// fully-buffered upstream response into the same SSE frames this live
/// path's own `feed_chunk` finds incrementally — same boundary rule
/// (`\n\n` or `\r\n\r\n`), reused rather than duplicated.
pub(crate) fn find_sse_frame_boundary(window: &[u8], search_from: usize) -> Option<(usize, usize)> {
    let mut pos = search_from.min(window.len());
    while let Some(rel) = window[pos..].iter().position(|&b| b == b'\n') {
        let nl = pos + rel;
        if nl >= 1 && window[nl - 1] == b'\r' && window.get(nl + 1..nl + 3) == Some(b"\r\n") {
            return Some((nl - 1, 4));
        }
        if window.get(nl + 1) == Some(&b'\n') {
            return Some((nl, 2));
        }
        pos = nl + 1;
    }
    None
}

struct A2aStreamFinalizer {
    gateway: Arc<Gateway>,
    snap: Arc<GatewaySnapshot>,
    ctx: RequestCtx,
    tenant: String,
    agent_id: String,
    route: String,
    method: String,
    request_id: String,
    policy: String,
    has_output: bool,
    has_output_model_armor: bool,
    started: Instant,
    agg_outcome: &'static str,
    total_scan_secs: f64,
    matched_scanners: Vec<String>,
    saw_rpc_error: bool,
    quota_lease: Option<QuotaLease>,
    span: Option<crate::trace_ctx::ActiveSpan>,
    trace_scope: Option<crate::trace_ctx::TaskTraceScope>,
    finalized: bool,
    /// The Synapse task id this stream is brokered against, if any — set
    /// once at construction (the SSE branch of `proxy_a2a_agent`) and
    /// threaded into the ledger row by `finalize` below, the same way
    /// `apply_task_mirroring` does for the unary path. `None` under
    /// `TasksMode::Disabled` or for a method with no task semantics.
    task_id: Option<String>,
    /// Task 17 (spec §5.7): the live path's claim on `task_id`'s lease, held
    /// for exactly as long as this finalizer is — which is exactly as long
    /// as the stream it is embedded in (`A2aSseStream::finalizer`), not only
    /// the request handler. `Drop`ping this field releases the lease the
    /// moment the stream itself is dropped, by any path: a clean EOF, a
    /// client disconnect, or a panic unwind — the same guarantee `dispatch.rs`'s
    /// `_lease` local gets from an ordinary function return. `None` whenever
    /// no lease was ever claimed: `TasksMode::Disabled`, a method with no
    /// task semantics, a brand-new task this same call just minted (nothing
    /// else can race an id that did not exist a moment ago), or a `LeaseConflict`
    /// the live path chose to proceed through (Ruling G, advisory not
    /// authoritative).
    ///
    /// Never read — its only job is to exist long enough to `Drop` at the
    /// right moment, exactly like `dispatch.rs`'s own `_lease` local.
    #[allow(dead_code)]
    live_lease: Option<LeaseGuard>,
}

impl A2aStreamFinalizer {
    fn finalize(&mut self, outcome: &'static str, ledger_status: &'static str) {
        if self.finalized {
            return;
        }
        self.finalized = true;
        if let Some(mut span) = self.span.take() {
            span.set_attribute(opentelemetry::KeyValue::new("synapse.outcome", outcome));
            if outcome == "ok" {
                span.finish_ok();
            } else {
                span.finish_err(outcome);
            }
        }
        if let Some(mut lease) = self.quota_lease.take() {
            if ledger_status == "ok" {
                lease.record_usage(0, 0.0);
            }
        }
        if self.has_output {
            self.matched_scanners.sort();
            self.matched_scanners.dedup();
            self.snap.guard.record_lane_output_scan(
                &self.policy,
                GuardLane::A2a,
                self.agg_outcome,
                self.total_scan_secs,
                &self.matched_scanners,
            );
        }
        self.gateway.metrics.a2a_request(
            &self.agent_id,
            &self.method,
            "stream",
            outcome,
            self.started.elapsed().as_secs_f64(),
        );
        enqueue_a2a_usage(
            &self.gateway,
            &self.snap,
            &self.ctx,
            &self.tenant,
            &self.agent_id,
            &self.route,
            &self.request_id,
            ledger_status,
            self.task_id.as_deref(),
        );
    }

    fn inspect_frame(
        &mut self,
        rpc_id: &Value,
        raw_frame_with_delim: Option<&[u8]>,
        frame_bytes: &[u8],
        delimiter: &[u8],
    ) -> FrameVerdict {
        let forward_untouched = || match raw_frame_with_delim {
            Some(slice) => FrameVerdict::Forward(Bytes::copy_from_slice(slice)),
            None => FrameVerdict::Forward(concat_frame(frame_bytes, delimiter)),
        };

        let frame_text = String::from_utf8_lossy(frame_bytes);
        let mut preserved_lines: Vec<&str> = Vec::new();
        let mut data_lines: Vec<&str> = Vec::new();

        for raw_line in frame_text.split('\n') {
            let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
            if let Some(rest) = line.strip_prefix("data:") {
                let payload = rest.strip_prefix(' ').unwrap_or(rest);
                data_lines.push(payload);
            } else if line == "data" {
                data_lines.push("");
            } else {
                preserved_lines.push(line);
            }
        }

        if data_lines.is_empty() {
            return forward_untouched();
        }

        let joined_data = data_lines.join("\n");
        let Ok(Value::Object(mut obj)) = serde_json::from_str::<Value>(joined_data.trim()) else {
            return forward_untouched();
        };

        if obj.get("error").is_some_and(|e| !e.is_null()) {
            self.saw_rpc_error = true;
        }

        if self.has_output {
            if let Some(result_mut) = obj.get_mut("result") {
                let scan_started = Instant::now();
                let scan = self.snap.guard.screen_output_segments(
                    &self.policy,
                    GuardLane::A2a,
                    a2a_result_leaves(result_mut),
                );
                self.total_scan_secs += scan_started.elapsed().as_secs_f64();
                self.matched_scanners.extend(scan.matched);
                self.agg_outcome = worse_outcome(self.agg_outcome, scan.outcome);

                if !scan.blockers.is_empty() {
                    let msg = format!("Response blocked by content policy '{}'", self.policy);
                    let data = json!({
                        "type": "content_policy_violation",
                        "policy": self.policy,
                        "scanners": scan.blockers,
                    });
                    return FrameVerdict::Block(format_terminal_error_event(
                        rpc_id,
                        -32001,
                        &msg,
                        Some(data),
                    ));
                }

                if scan.outcome == "masked" {
                    if let Ok(masked_json) = serde_json::to_string(&Value::Object(obj)) {
                        let line_sep = if delimiter.starts_with(b"\r\n") {
                            "\r\n"
                        } else {
                            "\n"
                        };
                        let mut out = String::new();
                        for l in preserved_lines {
                            out.push_str(l);
                            out.push_str(line_sep);
                        }
                        out.push_str("data: ");
                        out.push_str(&masked_json);
                        let mut bytes_out = out.into_bytes();
                        bytes_out.extend_from_slice(delimiter);
                        return FrameVerdict::Forward(Bytes::from(bytes_out));
                    }
                }
            }
        }

        forward_untouched()
    }
}

impl Drop for A2aStreamFinalizer {
    fn drop(&mut self) {
        if !self.finalized {
            let (outcome, status) = if self.saw_rpc_error {
                ("rpc_error", "error")
            } else {
                ("ok", "ok")
            };
            self.finalize(outcome, status);
        }
    }
}

enum FrameVerdict {
    Forward(Bytes),
    Block(Bytes),
}

enum QueuedSseStep {
    Frame {
        frame_bytes: Vec<u8>,
        delimiter: Vec<u8>,
    },
    FinalizeEof,
    UpstreamError(&'static str),
}

enum AsyncFrameVerdict {
    Forward(Bytes),
    Block {
        bytes: Bytes,
        ledger_status: &'static str,
    },
}

struct AsyncFrameInspection {
    saw_rpc_error: bool,
    scan_secs: f64,
    scan_outcome: Option<&'static str>,
    matched: Vec<String>,
    verdict: AsyncFrameVerdict,
}

async fn inspect_frame_async(
    guard: Arc<GuardEngine>,
    policy: String,
    rpc_id: Value,
    frame_bytes: Vec<u8>,
    delimiter: Vec<u8>,
) -> AsyncFrameInspection {
    let forward_untouched = || AsyncFrameInspection {
        saw_rpc_error: false,
        scan_secs: 0.0,
        scan_outcome: None,
        matched: Vec::new(),
        verdict: AsyncFrameVerdict::Forward(concat_frame(&frame_bytes, &delimiter)),
    };

    let frame_text = String::from_utf8_lossy(&frame_bytes);
    let mut preserved_lines: Vec<String> = Vec::new();
    let mut data_lines: Vec<&str> = Vec::new();

    for raw_line in frame_text.split('\n') {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        if let Some(rest) = line.strip_prefix("data:") {
            let payload = rest.strip_prefix(' ').unwrap_or(rest);
            data_lines.push(payload);
        } else if line == "data" {
            data_lines.push("");
        } else {
            preserved_lines.push(line.to_string());
        }
    }

    if data_lines.is_empty() {
        return forward_untouched();
    }

    let joined_data = data_lines.join("\n");
    let Ok(Value::Object(mut obj)) = serde_json::from_str::<Value>(joined_data.trim()) else {
        return forward_untouched();
    };

    let saw_rpc_error = obj.get("error").is_some_and(|e| !e.is_null());

    if let Some(result_mut) = obj.get_mut("result") {
        let scan_started = Instant::now();
        let res = guard
            .screen_output_segments_async(&policy, GuardLane::A2a, a2a_result_leaves(result_mut))
            .await;
        let scan_secs = scan_started.elapsed().as_secs_f64();

        match res {
            Err(GatewayError::GuardUnavailable { policy: pol }) => {
                let msg = format!("Guardrail policy '{pol}' unavailable");
                return AsyncFrameInspection {
                    saw_rpc_error,
                    scan_secs,
                    scan_outcome: Some("model_armor_error"),
                    matched: Vec::new(),
                    verdict: AsyncFrameVerdict::Block {
                        bytes: format_terminal_error_event(&rpc_id, -32002, &msg, None),
                        ledger_status: "error",
                    },
                };
            }
            Err(_) => {
                return AsyncFrameInspection {
                    saw_rpc_error,
                    scan_secs,
                    scan_outcome: Some("model_armor_error"),
                    matched: Vec::new(),
                    verdict: AsyncFrameVerdict::Block {
                        bytes: format_terminal_error_event(
                            &rpc_id,
                            -32603,
                            "Internal guardrail error",
                            None,
                        ),
                        ledger_status: "error",
                    },
                };
            }
            Ok(scan) => {
                if !scan.blockers.is_empty() {
                    let msg = format!("Response blocked by content policy '{policy}'");
                    let data = json!({
                        "type": "content_policy_violation",
                        "policy": policy,
                        "scanners": scan.blockers,
                    });
                    return AsyncFrameInspection {
                        saw_rpc_error,
                        scan_secs,
                        scan_outcome: Some(scan.outcome),
                        matched: scan.matched,
                        verdict: AsyncFrameVerdict::Block {
                            bytes: format_terminal_error_event(&rpc_id, -32001, &msg, Some(data)),
                            ledger_status: "blocked",
                        },
                    };
                }

                if scan.masked || scan.outcome == "masked" {
                    if let Ok(masked_json) = serde_json::to_string(&Value::Object(obj)) {
                        let line_sep = if delimiter.starts_with(b"\r\n") {
                            "\r\n"
                        } else {
                            "\n"
                        };
                        let mut out = String::new();
                        for l in &preserved_lines {
                            out.push_str(l);
                            out.push_str(line_sep);
                        }
                        out.push_str("data: ");
                        out.push_str(&masked_json);
                        let mut bytes_out = out.into_bytes();
                        bytes_out.extend_from_slice(&delimiter);
                        return AsyncFrameInspection {
                            saw_rpc_error,
                            scan_secs,
                            scan_outcome: Some(scan.outcome),
                            matched: scan.matched,
                            verdict: AsyncFrameVerdict::Forward(Bytes::from(bytes_out)),
                        };
                    }
                }

                return AsyncFrameInspection {
                    saw_rpc_error,
                    scan_secs,
                    scan_outcome: Some(scan.outcome),
                    matched: scan.matched,
                    verdict: AsyncFrameVerdict::Forward(concat_frame(&frame_bytes, &delimiter)),
                };
            }
        }
    }

    AsyncFrameInspection {
        saw_rpc_error,
        scan_secs: 0.0,
        scan_outcome: None,
        matched: Vec::new(),
        verdict: AsyncFrameVerdict::Forward(concat_frame(&frame_bytes, &delimiter)),
    }
}

fn format_terminal_error_event(
    rpc_id: &Value,
    code: i64,
    message: &str,
    data: Option<Value>,
) -> Bytes {
    let mut err_obj = json!({
        "code": code,
        "message": message,
    });
    if let Some(d) = data {
        err_obj["data"] = d;
    }
    let payload = json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "error": err_obj,
    });
    Bytes::from(format!("data: {payload}\n\n"))
}

/// One forwardable frame's event-log persistence outcome, paired with the
/// frame itself so the stream can still forward it (`Ok`) or know which
/// frame failed to persist (`Err`) once the future resolves.
type PersistResult = (
    Bytes,
    Result<crate::tasks::events::AppendOutcome, GatewayError>,
);

/// Extracts the JSON-RPC `result` value from one already-delimited SSE
/// frame, for the (bounded, at-most-once-per-stream) task-lifecycle checks
/// in `A2aSseStream::lifecycle_work_for` — deliberately a standalone
/// function rather than reusing `A2aStreamFinalizer::inspect_frame`'s own
/// `data:`-line extraction, since that method's job is producing a
/// `FrameVerdict` (forward/mask/block), not handing back the parsed value.
/// Returns `None` for anything that isn't a single `data:` JSON-RPC object
/// carrying a `result` — exactly the frames `derive_event_from_envelope`
/// and `extract_upstream_task_id` are documented to treat as carrying no
/// task signal at all.
fn parse_sse_result(frame: &[u8]) -> Option<Value> {
    let text = String::from_utf8_lossy(frame);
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
    let joined = data_lines.join("\n");
    let parsed: Value = serde_json::from_str(joined.trim()).ok()?;
    parsed.get("result").cloned()
}

/// The bounded (never-per-frame) task-lifecycle work one frame implies —
/// see `A2aSseStream::lifecycle_work_for`'s docs. Each field is `apply`ed
/// at most once across a stream's entire lifetime.
struct LifecycleWork {
    promote_working: bool,
    learned_upstream_id: Option<String>,
    /// Task 14 (closing Task 10's gap 1): a frame derived `UpstreamEvent::
    /// Frame(TaskState::InputRequired)`, bounded to fire at most once per
    /// stream by `lifecycle_work_for`'s own `reached_input_required` latch.
    /// Disjoint from `terminal` by construction — a single frame derives at
    /// most one `TaskState`, and `InputRequired` is never terminal.
    input_required: bool,
    terminal: Option<TaskState>,
}

impl LifecycleWork {
    async fn apply(self, gateway: &Gateway, agent_id: &str, task_id: &str) {
        if self.promote_working {
            apply_broker_event_and_record_metrics(
                gateway,
                agent_id,
                task_id,
                UpstreamEvent::Frame(TaskState::Working),
            )
            .await;
        }
        if let Some(upstream_id) = self.learned_upstream_id {
            if let Some(broker) = gateway.task_broker.as_ref() {
                let _ = broker.set_upstream_task_id(task_id, &upstream_id).await;
            }
        }
        if self.input_required {
            apply_broker_event_and_record_metrics(
                gateway,
                agent_id,
                task_id,
                UpstreamEvent::Frame(TaskState::InputRequired),
            )
            .await;
        }
        if let Some(state) = self.terminal {
            apply_broker_event_and_record_metrics(
                gateway,
                agent_id,
                task_id,
                UpstreamEvent::Frame(state),
            )
            .await;
        }
    }
}

struct A2aSseStream<S> {
    upstream: Option<S>,
    raw_buf: Vec<u8>,
    queued_steps: VecDeque<QueuedSseStep>,
    in_flight: Option<BoxFuture<'static, AsyncFrameInspection>>,
    /// Task 10: frames that passed guard inspection (`FrameVerdict::Forward`
    /// / `AsyncFrameVerdict::Forward`) and are waiting their turn to be
    /// persisted — see `persist_in_flight` — before reaching `pending_out`.
    /// Only ever populated when `event_log` is `Some`; otherwise a Forward
    /// verdict goes straight to `pending_out`, exactly as before Task 10.
    pending_persist: VecDeque<Bytes>,
    /// The in-flight `EventLog::append_then_forward` call for the frame at
    /// the front of `pending_persist`, if any. Polled every iteration of
    /// `poll_next`'s loop, the same way `in_flight` is.
    persist_in_flight: Option<BoxFuture<'static, PersistResult>>,
    /// A synthesized terminal frame (`FrameVerdict::Block`'s `-32001`)
    /// that arrived in the same `feed_chunk` call as one or more earlier
    /// `Forward` frames still waiting in `pending_persist`/
    /// `persist_in_flight`. Held here rather than pushed straight to
    /// `pending_out`, so the client cannot observe it ahead of a frame
    /// that was already forwardable before the block was ever detected —
    /// `poll_next` only moves it to `pending_out` once persistence has
    /// fully drained.
    pending_terminal: Option<Bytes>,
    pending_out: VecDeque<Bytes>,
    rpc_id: Value,
    done: bool,
    finalizer: A2aStreamFinalizer,
    /// `Some` only when this stream is tied to a brokered task (spec §5.2,
    /// Task 10's `STREAM_OPENING_METHODS` wiring) — `None` under
    /// `TasksMode::Disabled` or for a method with no task semantics, in
    /// which case frames are forwarded without ever being persisted.
    event_log: Option<Arc<EventLog>>,
    task_id: Option<String>,
    /// Finding 3 (review round 1): whether this stream has already
    /// promoted its task past `Submitted`. Set at most once, on the first
    /// successfully-persisted frame, regardless of that frame's content —
    /// see `lifecycle_work_for`'s docs for why this is bounded rather than
    /// per-frame.
    promoted_to_working: bool,
    /// Whether a frame has already been seen deriving a terminal state.
    /// Set at most once, so a buggy upstream repeating a terminal-looking
    /// frame cannot re-trigger `apply` for every one of them.
    reached_terminal: bool,
    /// Whether a frame has already been seen deriving `TaskState::
    /// InputRequired` (Task 14's closure of Task 10's gap 1: `lifecycle_
    /// work_for` previously dropped every non-terminal signal but the
    /// initial `Submitted -> Working` promotion, so an `input-required`
    /// frame on a stream-minted task never transitioned the record and
    /// `notify_input_required` never fired for it). Same bounded-once
    /// shape as `reached_terminal` — Task 10's ruling that transitions must
    /// never become per-frame applies here identically.
    reached_input_required: bool,
    /// Cached upstream agent task id for live id translation (spec §5.6,
    /// Task 12 gap 2 — the live path's own counterpart to
    /// `events::translate_frame`'s replay-path translation, reused rather
    /// than duplicated via `translate_outbound` below). Seeded at
    /// construction from `TaskCallCtx::upstream_id` when this stream
    /// continues a task whose upstream id a prior call already learned;
    /// otherwise `None` until whichever frame first carries one teaches it
    /// — see `translate_outbound`, called from `queue_forward`, this
    /// type's single Forward chokepoint, strictly before any frame reaches
    /// `pending_persist`/`pending_out`.
    upstream_task_id: Option<String>,
    /// Whether `upstream_task_id` has already been written back to the
    /// broker (`LifecycleWork::apply`'s `set_upstream_task_id` call).
    /// `true` from construction when it was seeded already-known (the
    /// broker already has it — nothing to write), set `true` the one time
    /// this stream itself records a freshly learned value, and never
    /// written again after that.
    upstream_task_id_recorded: bool,
}

impl<S> A2aSseStream<S> {
    fn new(
        upstream: S,
        rpc_id: Value,
        finalizer: A2aStreamFinalizer,
        event_log: Option<Arc<EventLog>>,
        task_id: Option<String>,
        upstream_task_id: Option<String>,
    ) -> Self {
        let upstream_task_id_recorded = upstream_task_id.is_some();
        Self {
            upstream: Some(upstream),
            raw_buf: Vec::new(),
            queued_steps: VecDeque::new(),
            in_flight: None,
            pending_persist: VecDeque::new(),
            persist_in_flight: None,
            pending_terminal: None,
            pending_out: VecDeque::new(),
            rpc_id,
            done: false,
            finalizer,
            event_log,
            task_id,
            promoted_to_working: false,
            reached_terminal: false,
            reached_input_required: false,
            upstream_task_id,
            upstream_task_id_recorded,
        }
    }

    /// Routes one forwardable frame to persistence (Task 10, when this
    /// stream carries an `event_log`) or straight to `pending_out`
    /// (`TasksMode::Disabled`, or no task resolved for this call —
    /// byte-identical to pre-Task-10 behavior). Every `FrameVerdict::
    /// Forward` / `AsyncFrameVerdict::Forward` site in this type must call
    /// this rather than pushing to `pending_out` directly, so persistence
    /// can never be bypassed by a future call site that forgets about it.
    ///
    /// Task 12 gap 2 (spec §5.6): also the single chokepoint id
    /// translation runs through — `translate_outbound` below — so a frame
    /// is translated to the Synapse id exactly once, before it is either
    /// persisted or forwarded, and the two always see byte-identical
    /// content (load-bearing for `frames_are_persisted_before_they_reach_
    /// the_client`'s own byte-for-byte assertion).
    fn queue_forward(&mut self, bytes: Bytes) {
        let bytes = self.translate_outbound(bytes);
        match self.event_log.is_some() {
            true => self.pending_persist.push_back(bytes),
            false => self.pending_out.push_back(bytes),
        }
    }

    /// Translates `frame`'s task id from the upstream agent's own id to
    /// this stream's Synapse id (spec §5.6), reusing
    /// `events::translate_frame` — not a second translator — exactly as
    /// the replay path (`EventLog::replay_then_tail`) does. Learns
    /// `upstream_task_id` from `frame` itself the first time one is not
    /// yet known, so the very frame that first reveals it is translated
    /// too, not only the ones after it.
    ///
    /// A `None` `task_id` (no brokered task for this call —
    /// `TasksMode::Disabled`, or a method with no task semantics) passes
    /// `frame` through unchanged, byte-identical to before this gap was
    /// closed. A `None` `upstream_task_id` (nothing learned yet) is
    /// `translate_frame`/`rewrite_outbound`'s own documented no-op —
    /// nothing yet to find and replace, never an invented translation.
    fn translate_outbound(&mut self, frame: Bytes) -> Bytes {
        let Some(task_id) = self.task_id.clone() else {
            return frame;
        };
        if self.upstream_task_id.is_none() {
            self.upstream_task_id = parse_sse_result(&frame)
                .as_ref()
                .and_then(extract_upstream_task_id);
        }
        crate::tasks::events::translate_frame(&frame, &task_id, self.upstream_task_id.as_deref())
    }

    /// Spawns the persistence future for the frame at the front of
    /// `pending_persist`. Only called when `persist_in_flight` is `None`
    /// and `pending_persist` is non-empty, so frames are persisted (and
    /// therefore forwarded) strictly in arrival order, one at a time.
    ///
    /// Finding 3 (review round 1): also folds in `lifecycle_work_for`'s
    /// bounded task-lifecycle bookkeeping (at most one `Working` promotion,
    /// one terminal transition, and one upstream-id capture per *stream*,
    /// never per frame) into the same future, awaited only when the append
    /// itself succeeds — a `Broker`-mode append failure aborts the stream
    /// anyway, so there is nothing left to apply lifecycle changes for.
    fn spawn_persist(&mut self, frame: Bytes) {
        let (Some(event_log), Some(task_id)) = (self.event_log.clone(), self.task_id.clone())
        else {
            // Defensive only: `queue_forward` never populates
            // `pending_persist` unless `event_log` (and, by construction,
            // `task_id`) is `Some`.
            self.pending_out.push_back(frame);
            return;
        };
        let lifecycle = self.lifecycle_work_for(&frame);
        let gateway = self.finalizer.gateway.clone();
        let agent_id = self.finalizer.agent_id.clone();
        self.persist_in_flight = Some(Box::pin(async move {
            let outcome = event_log.append_then_forward(&task_id, &frame).await;
            if outcome.is_ok() {
                lifecycle.apply(&gateway, &agent_id, &task_id).await;
            }
            (frame, outcome)
        }));
    }

    /// Computes this frame's (at-most-once-per-stream) task-lifecycle
    /// bookkeeping and marks the corresponding flags so later frames don't
    /// repeat it. Finding 3 from the first review round requires that a
    /// stream-minted task progress past `Submitted` and eventually reach a
    /// terminal state, and that the upstream agent's own id be captured,
    /// *without* adding a store write (an `apply` call) on every single
    /// frame the way the event-log append already does. This method only
    /// ever *decides* what to do, synchronously and cheaply (one SSE
    /// `data:` parse, no I/O); `LifecycleWork::apply` is what actually
    /// performs the bounded number of resulting store writes.
    fn lifecycle_work_for(&mut self, frame: &Bytes) -> LifecycleWork {
        let result = parse_sse_result(frame);

        let promote_working = !self.promoted_to_working;
        self.promoted_to_working = true;

        // `frame` has already passed through `translate_outbound` (called
        // from `queue_forward`, strictly before any frame reaches
        // `pending_persist` and therefore this method) — its task-id keys
        // now hold the Synapse id, not the upstream one, so re-extracting
        // from these bytes here would read back the very id this stream
        // just wrote in. This consumes the cache `translate_outbound`
        // already populated instead.
        let learned_upstream_id = (!self.upstream_task_id_recorded)
            .then(|| self.upstream_task_id.clone())
            .flatten();
        if learned_upstream_id.is_some() {
            self.upstream_task_id_recorded = true;
        }

        // Task 14 (closing Task 10's gap 1): the same bounded-once shape as
        // `terminal` below, so an `input-required` frame on a stream-minted
        // task actually transitions the record (and fires
        // `notify_input_required`, via `apply_broker_event_and_record_
        // metrics` -> `TaskBroker::apply` -> `notify_push`) instead of being
        // silently dropped the way every non-terminal, non-initial signal
        // was before this fix. Checked before `terminal` so a frame that is
        // actually terminal is never miscounted as input-required — the two
        // are mutually exclusive derivations of the same single `state`.
        let input_required = result
            .as_ref()
            .filter(|_| !self.reached_input_required)
            .and_then(derive_event_from_envelope)
            .is_some_and(|event| matches!(event, UpstreamEvent::Frame(TaskState::InputRequired)));
        if input_required {
            self.reached_input_required = true;
        }

        let terminal = result
            .as_ref()
            .filter(|_| !self.reached_terminal)
            .and_then(derive_event_from_envelope)
            .and_then(|event| match event {
                UpstreamEvent::Frame(state) if state.is_terminal() => Some(state),
                _ => None,
            });
        if terminal.is_some() {
            self.reached_terminal = true;
        }

        LifecycleWork {
            promote_working,
            learned_upstream_id,
            input_required,
            terminal,
        }
    }

    fn abort_with_upstream_error(&mut self, message: &str) {
        self.raw_buf.clear();
        self.queued_steps.clear();
        self.pending_persist.clear();
        self.in_flight = None;
        self.persist_in_flight = None;
        self.upstream = None;
        self.done = true;
        self.finalizer.finalize("upstream_error", "error");
        let ev = format_terminal_error_event(&self.rpc_id, -32003, message, None);
        self.pending_out.push_back(ev);
    }

    /// Task 10: `TasksMode::Broker`'s append-failure path (spec §5.4) —
    /// fails the stream with JSON-RPC `-32002` rather than let the client
    /// observe a frame the store never durably recorded.
    fn abort_with_task_log_failure(&mut self, message: &str) {
        self.raw_buf.clear();
        self.queued_steps.clear();
        self.pending_persist.clear();
        self.in_flight = None;
        self.persist_in_flight = None;
        self.upstream = None;
        self.done = true;
        self.finalizer.finalize("upstream_error", "error");
        let ev = format_terminal_error_event(&self.rpc_id, -32002, message, None);
        self.pending_out.push_back(ev);
    }

    fn feed_chunk(&mut self, chunk: &[u8]) {
        for slice in chunk.chunks(SSE_FEED_SLICE_BYTES) {
            if self.done {
                return;
            }
            let prev_len = self.raw_buf.len();
            self.raw_buf.extend_from_slice(slice);

            let mut consumed = 0usize;
            let mut search_from = prev_len.saturating_sub(3);

            while let Some((frame_end, delim_len)) =
                find_sse_frame_boundary(&self.raw_buf[consumed..], search_from)
            {
                if frame_end > MAX_SSE_FRAME_BYTES {
                    self.abort_with_upstream_error("Upstream SSE frame exceeds 4 MiB limit");
                    return;
                }

                let raw_total = frame_end + delim_len;
                let raw_slice = &self.raw_buf[consumed..consumed + raw_total];
                let frame_bytes = &raw_slice[..frame_end];
                let delimiter = &raw_slice[frame_end..];

                if self.finalizer.has_output_model_armor {
                    self.queued_steps.push_back(QueuedSseStep::Frame {
                        frame_bytes: frame_bytes.to_vec(),
                        delimiter: delimiter.to_vec(),
                    });
                    consumed += raw_total;
                    search_from = 0;
                    continue;
                }

                match self.finalizer.inspect_frame(
                    &self.rpc_id,
                    Some(raw_slice),
                    frame_bytes,
                    delimiter,
                ) {
                    FrameVerdict::Forward(bytes) => {
                        self.queue_forward(bytes);
                        consumed += raw_total;
                        search_from = 0;
                    }
                    FrameVerdict::Block(err_frame) => {
                        // Finding 2 (review round 1): an earlier `Forward`
                        // frame from this same chunk may still be sitting
                        // in `pending_persist`/`persist_in_flight`,
                        // unpersisted. The terminal frame must never reach
                        // the client ahead of it, so it is held in
                        // `pending_terminal` rather than pushed to
                        // `pending_out` directly — `poll_next` flushes it
                        // only once persistence has fully drained.
                        self.raw_buf.clear();
                        self.upstream = None;
                        self.done = true;
                        self.finalizer.finalize("blocked", "blocked");
                        self.pending_terminal = Some(err_frame);
                        return;
                    }
                }
            }

            if consumed > 0 {
                self.raw_buf.drain(..consumed);
            }

            if self.raw_buf.len() > MAX_SSE_FRAME_BYTES {
                self.abort_with_upstream_error("Upstream SSE frame exceeds 4 MiB limit");
                return;
            }
        }
    }

    fn handle_eof(&mut self) {
        self.upstream = None;

        let trailing = std::mem::take(&mut self.raw_buf);
        let trimmed = trim_trailing_crlf(&trailing);

        if self.finalizer.has_output_model_armor {
            if !trimmed.is_empty() {
                if trimmed.len() > MAX_SSE_FRAME_BYTES {
                    self.abort_with_upstream_error("Upstream SSE frame exceeds 4 MiB limit");
                    return;
                }
                self.queued_steps.push_back(QueuedSseStep::Frame {
                    frame_bytes: trimmed.to_vec(),
                    delimiter: b"\n\n".to_vec(),
                });
            }
            self.queued_steps.push_back(QueuedSseStep::FinalizeEof);
            return;
        }

        self.done = true;
        if !trimmed.is_empty() {
            if trimmed.len() > MAX_SSE_FRAME_BYTES {
                self.abort_with_upstream_error("Upstream SSE frame exceeds 4 MiB limit");
                return;
            }
            match self
                .finalizer
                .inspect_frame(&self.rpc_id, None, trimmed, b"\n\n")
            {
                FrameVerdict::Forward(bytes) => self.queue_forward(bytes),
                FrameVerdict::Block(err_frame) => {
                    self.finalizer.finalize("blocked", "blocked");
                    self.pending_out.push_back(err_frame);
                    return;
                }
            }
        }

        let (outcome, status) = if self.finalizer.saw_rpc_error {
            ("rpc_error", "error")
        } else {
            ("ok", "ok")
        };
        self.finalizer.finalize(outcome, status);
    }
}

fn concat_frame(frame_bytes: &[u8], delimiter: &[u8]) -> Bytes {
    let mut v = Vec::with_capacity(frame_bytes.len() + delimiter.len());
    v.extend_from_slice(frame_bytes);
    v.extend_from_slice(delimiter);
    Bytes::from(v)
}

fn trim_trailing_crlf(mut bytes: &[u8]) -> &[u8] {
    while let Some((&last, rest)) = bytes.split_last() {
        if last == b'\r' || last == b'\n' {
            bytes = rest;
        } else {
            break;
        }
    }
    bytes
}

impl<S, E> Stream for A2aSseStream<S>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    type Item = Result<Bytes, Infallible>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        loop {
            if let Some(next_bytes) = this.pending_out.pop_front() {
                return Poll::Ready(Some(Ok(next_bytes)));
            }

            // Task 10: persist-then-forward. A frame already queued for
            // persistence must finish (or fail) its append before anything
            // else in this stream makes progress — in particular, before
            // the *next* queued frame starts its own append — so frames
            // reach the store, and therefore `pending_out`, strictly in
            // arrival order.
            if let Some(ref mut fut) = this.persist_in_flight {
                match fut.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready((frame, outcome)) => {
                        this.persist_in_flight = None;
                        match outcome {
                            Ok(_) => this.pending_out.push_back(frame),
                            Err(err) => this.abort_with_task_log_failure(&err.to_string()),
                        }
                        continue;
                    }
                }
            }

            // Reached only once `persist_in_flight` is confirmed `None`
            // above. While a frame is still waiting to be persisted, that
            // frame (and therefore ordering) takes priority over flushing
            // `pending_terminal` — see Finding 2 (review round 1) and the
            // field's own doc.
            if this.persist_in_flight.is_none() {
                match this.pending_persist.pop_front() {
                    Some(frame) => {
                        this.spawn_persist(frame);
                        continue;
                    }
                    None => {
                        if let Some(terminal) = this.pending_terminal.take() {
                            this.pending_out.push_back(terminal);
                            continue;
                        }
                    }
                }
            }

            if let Some(ref mut fut) = this.in_flight {
                match fut.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(insp) => {
                        this.in_flight = None;
                        if insp.saw_rpc_error {
                            this.finalizer.saw_rpc_error = true;
                        }
                        this.finalizer.total_scan_secs += insp.scan_secs;
                        this.finalizer.matched_scanners.extend(insp.matched);
                        if let Some(out) = insp.scan_outcome {
                            this.finalizer.agg_outcome =
                                worse_outcome(this.finalizer.agg_outcome, out);
                        }
                        match insp.verdict {
                            AsyncFrameVerdict::Forward(bytes) => {
                                this.queue_forward(bytes);
                            }
                            AsyncFrameVerdict::Block {
                                bytes,
                                ledger_status,
                            } => {
                                this.raw_buf.clear();
                                this.queued_steps.clear();
                                this.upstream = None;
                                this.done = true;
                                this.finalizer.finalize("blocked", ledger_status);
                                this.pending_out.push_back(bytes);
                            }
                        }
                        continue;
                    }
                }
            }

            if let Some(step) = this.queued_steps.pop_front() {
                match step {
                    QueuedSseStep::Frame {
                        frame_bytes,
                        delimiter,
                    } => {
                        let guard = this.finalizer.snap.guard.clone();
                        let pol = this.finalizer.policy.clone();
                        let rpc_id = this.rpc_id.clone();
                        let trace_scope = this.finalizer.trace_scope.clone();
                        this.in_flight = Some(Box::pin(async move {
                            let fut =
                                inspect_frame_async(guard, pol, rpc_id, frame_bytes, delimiter);
                            match trace_scope {
                                Some(scope) => crate::trace_ctx::with_trace_scope(scope, fut).await,
                                None => fut.await,
                            }
                        }));
                        continue;
                    }
                    QueuedSseStep::FinalizeEof => {
                        this.done = true;
                        let (outcome, status) = if this.finalizer.saw_rpc_error {
                            ("rpc_error", "error")
                        } else {
                            ("ok", "ok")
                        };
                        this.finalizer.finalize(outcome, status);
                        continue;
                    }
                    QueuedSseStep::UpstreamError(msg) => {
                        this.abort_with_upstream_error(msg);
                        continue;
                    }
                }
            }

            if this.done {
                return Poll::Ready(None);
            }

            let Some(ref mut upstream) = this.upstream else {
                this.done = true;
                return Poll::Ready(None);
            };

            match upstream.poll_next_unpin(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(chunk))) => {
                    this.feed_chunk(&chunk);
                }
                Poll::Ready(Some(Err(err))) => {
                    tracing::warn!(
                        target: "synapse::a2a",
                        agent = %this.finalizer.agent_id,
                        method = %this.finalizer.method,
                        error = %err,
                        "upstream A2A SSE stream read failed"
                    );
                    if this.finalizer.has_output_model_armor && !this.queued_steps.is_empty() {
                        this.upstream = None;
                        this.raw_buf.clear();
                        this.queued_steps
                            .push_back(QueuedSseStep::UpstreamError("Upstream stream interrupted"));
                    } else {
                        this.abort_with_upstream_error("Upstream stream interrupted");
                    }
                }
                Poll::Ready(None) => {
                    this.handle_eof();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    use crate::guard::GuardrailsConfig;
    use crate::ledger::{InMemoryLedger, LedgerHandle, LedgerStore};
    use crate::pricing::PricingTable;
    use crate::providers::Catalog;
    use crate::routing::table::RouteTable;
    use crate::telemetry::{scrape, test_metrics};

    fn build_test_gateway(
        guardrails_toml: Option<&str>,
    ) -> (
        Arc<Gateway>,
        Arc<InMemoryLedger>,
        crate::telemetry::MetricsExporter,
    ) {
        let (metrics, exporter) = test_metrics();
        let routes = RouteTable::from_toml_str("[routes.\"dummy\"]\nlegs = []").unwrap();
        let catalog = Catalog::build(
            &HashMap::new(),
            &routes.referenced_providers(),
            Duration::from_secs(5),
        )
        .unwrap();
        let store = Arc::new(InMemoryLedger::default());
        let ledger = LedgerHandle::spawn_with_metrics(
            store.clone() as Arc<dyn LedgerStore>,
            64,
            metrics.clone(),
        );
        let mut builder = Gateway::builder()
            .routes(routes)
            .catalog(catalog)
            .pricing(PricingTable::default())
            .ledger(ledger)
            .metrics(metrics);
        if let Some(g) = guardrails_toml {
            builder = builder.guardrails(GuardrailsConfig::from_toml_str(g).unwrap());
        }
        (Arc::new(builder.build().unwrap()), store, exporter)
    }

    /// Regression for Finding 2 (review round 1): a single upstream chunk
    /// can carry a `Forward` frame immediately followed by a `Block` frame
    /// (`find_sse_frame_boundary_picks_earliest_mixed_crlf_or_lf_boundary`
    /// and the trickled-slices test below both already prove multiple
    /// complete frames can land in one chunk). The earlier, legitimately
    /// forwardable frame must reach the client — and the store — before
    /// the synthesized `-32001` block frame, even though the block frame
    /// is detected and queued to `pending_out` candidates synchronously
    /// within the same `feed_chunk` call.
    #[tokio::test]
    async fn forward_frame_ahead_of_a_later_blocked_frame_in_the_same_chunk_is_persisted_and_observed_first(
    ) {
        let guardrails_toml = r#"
            [guardrails.block_policy]
            scanners = []
            output_scanners = [
                { type = "ban_substrings", substrings = ["FORBIDDEN_SSE_LEAK"] }
            ]
        "#;
        let (gw, _ledger, _exporter) = build_test_gateway(Some(guardrails_toml));

        let task_store: Arc<dyn synapse_task_store::TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let broker = Arc::new(TaskBroker::new(
            task_store,
            crate::tasks::TasksMode::Broker,
            crate::tasks::TaskLimits::default(),
        ));
        let task_id = broker
            .create(NewTask {
                agent_id: "block-agent".into(),
                tenant: "tenant".into(),
                workspace: None,
                user: None,
                context_id: None,
            })
            .await
            .unwrap()
            .task_id;
        let event_log = Arc::new(crate::tasks::events::EventLog::new(
            broker.clone(),
            gw.metrics().clone(),
        ));

        let finalizer = A2aStreamFinalizer {
            gateway: gw.clone(),
            snap: gw.snapshot(),
            ctx: RequestCtx::default(),
            tenant: "tenant".into(),
            agent_id: "block-agent".into(),
            route: "a2a:block-agent".into(),
            method: "message/stream".into(),
            request_id: "req-block".into(),
            policy: "block_policy".into(),
            has_output: true,
            has_output_model_armor: false,
            started: Instant::now(),
            agg_outcome: "pass",
            total_scan_secs: 0.0,
            matched_scanners: Vec::new(),
            saw_rpc_error: false,
            quota_lease: None,
            span: None,
            trace_scope: None,
            finalized: false,
            task_id: Some(task_id.clone()),
            live_lease: None,
        };

        let safe_frame = format!(
            "data: {}\n\n",
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": { "kind": "message", "role": "agent", "parts": [{ "kind": "text", "text": "safe content" }] }
            })
        );
        let blocked_frame = format!(
            "data: {}\n\n",
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": { "kind": "message", "role": "agent", "parts": [{ "kind": "text", "text": "FORBIDDEN_SSE_LEAK" }] }
            })
        );
        // Both frames arrive in ONE chunk, exercising `feed_chunk`'s
        // synchronous multi-frame-per-chunk loop rather than two separate
        // `poll_next` iterations.
        let combined = Bytes::from(format!("{safe_frame}{blocked_frame}"));
        let upstream = futures::stream::iter(vec![Ok::<_, std::io::Error>(combined)]);

        let mut sse = A2aSseStream::new(
            upstream,
            json!(1),
            finalizer,
            Some(event_log),
            Some(task_id.clone()),
            None,
        );

        let mut outputs = Vec::new();
        while let Some(Ok(chunk)) = sse.next().await {
            outputs.push(chunk);
        }

        assert_eq!(
            outputs.len(),
            2,
            "exactly the safe frame then the block error: {outputs:?}"
        );
        assert!(
            std::str::from_utf8(&outputs[0])
                .unwrap()
                .contains("safe content"),
            "the already-forwardable frame must be observed FIRST: {outputs:?}"
        );
        assert!(
            std::str::from_utf8(&outputs[1]).unwrap().contains("-32001"),
            "the block error must come second, after the earlier frame: {outputs:?}"
        );

        let events = broker.read_events(&task_id, 0, 10).await.unwrap();
        assert_eq!(
            events.len(),
            1,
            "only the forwarded frame is persisted, never the synthetic block frame"
        );
        assert_eq!(events[0].event_type, crate::tasks::events::FRAME_EVENT_TYPE);
    }

    #[test]
    fn find_sse_frame_boundary_picks_earliest_mixed_crlf_or_lf_boundary() {
        assert_eq!(
            find_sse_frame_boundary(b"data: 1\n\ndata: 2\r\n\r\n", 0),
            Some((7, 2))
        );
        assert_eq!(
            find_sse_frame_boundary(b"data: 1\r\n\r\ndata: 2\n\n", 0),
            Some((7, 4))
        );
        assert_eq!(find_sse_frame_boundary(b"data: partial\r\n\r", 0), None);
        // Incremental boundary detection across split \r\n\r\n
        let buf = b"data: hello\r\n\r\n";
        let prev_len = buf.len() - 1;
        assert_eq!(
            find_sse_frame_boundary(buf, prev_len.saturating_sub(3)),
            Some((11, 4))
        );
    }

    #[tokio::test]
    async fn sse_trickled_64b_slices_scan_in_linear_time_and_parse_multi_frame_chunks() {
        let (gw, _store, _exporter) = build_test_gateway(None);

        // 1. Multi-frame single chunk with trailing partial frame:
        let multi_finalizer = A2aStreamFinalizer {
            snap: gw.snapshot(),
            gateway: gw.clone(),
            ctx: RequestCtx::default(),
            tenant: "acme".into(),
            agent_id: "multi-agent".into(),
            route: "a2a:multi-agent".into(),
            method: "message/stream".into(),
            request_id: "req-multi".into(),
            policy: "default".into(),
            has_output: false,
            has_output_model_armor: false,
            started: Instant::now(),
            agg_outcome: "pass",
            total_scan_secs: 0.0,
            matched_scanners: Vec::new(),
            saw_rpc_error: false,
            quota_lease: None,
            span: None,
            trace_scope: None,
            finalized: true,
            task_id: None,
            live_lease: None,
        };
        let mut multi_sse = A2aSseStream::new(
            futures::stream::empty::<Result<Bytes, std::io::Error>>(),
            json!(1),
            multi_finalizer,
            None,
            None,
            None,
        );
        multi_sse.feed_chunk(
            b"event: a\r\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\r\n\r\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n\ndata: partial",
        );
        assert_eq!(multi_sse.pending_out.len(), 2);
        assert_eq!(multi_sse.raw_buf, b"data: partial");
        multi_sse.feed_chunk(b"_rest\r\n\r\n");
        assert_eq!(multi_sse.pending_out.len(), 3);
        assert!(multi_sse.raw_buf.is_empty());

        // 2. Trickled 64-byte chunks up to MAX_SSE_FRAME_BYTES + 1 complete in linear time (<50ms):
        let trickle_finalizer = A2aStreamFinalizer {
            snap: gw.snapshot(),
            gateway: gw,
            ctx: RequestCtx::default(),
            tenant: "acme".into(),
            agent_id: "trickle-agent".into(),
            route: "a2a:trickle-agent".into(),
            method: "message/stream".into(),
            request_id: "req-trickle".into(),
            policy: "default".into(),
            has_output: false,
            has_output_model_armor: false,
            started: Instant::now(),
            agg_outcome: "pass",
            total_scan_secs: 0.0,
            matched_scanners: Vec::new(),
            saw_rpc_error: false,
            quota_lease: None,
            span: None,
            trace_scope: None,
            finalized: false,
            task_id: None,
            live_lease: None,
        };
        let mut trickle_sse = A2aSseStream::new(
            futures::stream::empty::<Result<Bytes, std::io::Error>>(),
            json!(99),
            trickle_finalizer,
            None,
            None,
            None,
        );
        let slice_64 = [b'x'; 64];
        let total_slices = (MAX_SSE_FRAME_BYTES / 64) + 1;
        let bench_start = Instant::now();
        for _ in 0..total_slices {
            trickle_sse.feed_chunk(&slice_64);
        }
        let elapsed = bench_start.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "expected linear-time SSE scan < 2s, took {elapsed:?}"
        );
        assert!(trickle_sse.done);
        assert_eq!(trickle_sse.pending_out.len(), 1);
        let term = std::str::from_utf8(&trickle_sse.pending_out[0]).unwrap();
        assert!(term.contains(r#""code":-32003"#), "{term}");
    }

    #[tokio::test]
    async fn sse_frame_overflow_emits_terminal_32003_and_records_upstream_error() {
        let (gw, store, exporter) = build_test_gateway(None);
        let finalizer = A2aStreamFinalizer {
            snap: gw.snapshot(),
            gateway: gw,
            ctx: RequestCtx::default(),
            tenant: "acme".into(),
            agent_id: "overflow-agent".into(),
            route: "a2a:overflow-agent".into(),
            method: "message/stream".into(),
            request_id: "req-ovf".into(),
            policy: "default".into(),
            has_output: false,
            has_output_model_armor: false,
            started: Instant::now(),
            agg_outcome: "pass",
            total_scan_secs: 0.0,
            matched_scanners: Vec::new(),
            saw_rpc_error: false,
            quota_lease: None,
            span: None,
            trace_scope: None,
            finalized: false,
            task_id: None,
            live_lease: None,
        };

        let huge = Bytes::from(vec![b'a'; MAX_SSE_FRAME_BYTES + 128]);
        let upstream = futures::stream::iter(vec![Ok::<_, std::io::Error>(huge)]);
        let mut sse = A2aSseStream::new(upstream, json!(42), finalizer, None, None, None);

        let mut collected = Vec::new();
        while let Some(Ok(chunk)) = sse.next().await {
            collected.extend_from_slice(&chunk);
        }
        let text = std::str::from_utf8(&collected).unwrap();
        assert!(text.contains(r#""code":-32003"#), "{text}");
        assert!(text.contains(r#""id":42"#), "{text}");

        for _ in 0..100 {
            if !store.entries().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let entries = store.entries();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].status, "error");

        let prom = scrape(&exporter);
        assert!(
            prom.lines().any(|l| {
                l == r#"synapse_a2a_requests_total{agent="overflow-agent",method="message/stream",mode="stream",outcome="upstream_error"} 1"#
            }),
            "{prom}"
        );
    }

    #[tokio::test]
    async fn sse_trailing_frame_without_final_blank_line_is_screened_and_drop_finalizes_once() {
        let guardrails = r#"
            [guardrails.mask_out]
            scanners = []
            output_scanners = [{ type = "ban_substrings", substrings = ["SECRET_TAIL"], action = "mask" }]
        "#;
        let (gw, store, exporter) = build_test_gateway(Some(guardrails));

        // 1. Trailing EOF frame without \n\n is masked and emitted.
        let finalizer = A2aStreamFinalizer {
            snap: gw.snapshot(),
            gateway: gw.clone(),
            ctx: RequestCtx::default(),
            tenant: "acme".into(),
            agent_id: "tail-agent".into(),
            route: "a2a:tail-agent".into(),
            method: "message/stream".into(),
            request_id: "req-tail".into(),
            policy: "mask_out".into(),
            has_output: true,
            has_output_model_armor: false,
            started: Instant::now(),
            agg_outcome: "pass",
            total_scan_secs: 0.0,
            matched_scanners: Vec::new(),
            saw_rpc_error: false,
            quota_lease: None,
            span: None,
            trace_scope: None,
            finalized: false,
            task_id: None,
            live_lease: None,
        };
        let tail_frame = format!(
            "data: {}",
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": { "parts": [{ "text": "value=SECRET_TAIL" }] }
            })
        );
        let upstream =
            futures::stream::iter(vec![Ok::<_, std::io::Error>(Bytes::from(tail_frame))]);
        let mut sse = A2aSseStream::new(upstream, json!(1), finalizer, None, None, None);
        let mut out = Vec::new();
        while let Some(Ok(c)) = sse.next().await {
            out.extend_from_slice(&c);
        }
        let text = std::str::from_utf8(&out).unwrap();
        assert!(text.contains("[REDACTED:ban_substrings]"), "{text}");
        assert!(text.ends_with("\n\n"), "{text}");

        // 2. Client disconnect mid-stream (Drop before EOF) records metrics & ledger once.
        {
            let disconnect_finalizer = A2aStreamFinalizer {
                snap: gw.snapshot(),
                gateway: gw,
                ctx: RequestCtx::default(),
                tenant: "acme".into(),
                agent_id: "drop-agent".into(),
                route: "a2a:drop-agent".into(),
                method: "message/stream".into(),
                request_id: "req-drop".into(),
                policy: "mask_out".into(),
                has_output: true,
                has_output_model_armor: false,
                started: Instant::now(),
                agg_outcome: "pass",
                total_scan_secs: 0.0,
                matched_scanners: Vec::new(),
                saw_rpc_error: false,
                quota_lease: None,
                span: None,
                trace_scope: None,
                finalized: false,
                task_id: None,
                live_lease: None,
            };
            let pending_upstream = futures::stream::pending::<Result<Bytes, std::io::Error>>();
            let _dropped_stream = A2aSseStream::new(
                pending_upstream,
                json!(2),
                disconnect_finalizer,
                None,
                None,
                None,
            );
        }

        for _ in 0..100 {
            if store.entries().len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(store.entries().len(), 2);

        let prom = scrape(&exporter);
        assert!(
            prom.lines().any(|l| {
                l == r#"synapse_a2a_requests_total{agent="drop-agent",method="message/stream",mode="stream",outcome="ok"} 1"#
            }),
            "{prom}"
        );
    }

    #[tokio::test]
    async fn a2a_surface_enforces_quotas_on_discovery_unary_and_sse_stream() {
        use axum::routing::post as axum_post;
        use http_body_util::BodyExt;
        use tower::ServiceExt as _;

        // Upstream mock A2A agent supporting both unary `message/send` and gated SSE `message/stream`.
        let (sse_tx, sse_rx) = tokio::sync::mpsc::channel::<Result<Bytes, Infallible>>(4);
        let sse_rx_slot = Arc::new(parking_lot::Mutex::new(Some(sse_rx)));
        let slot_clone = Arc::clone(&sse_rx_slot);
        let upstream_app = Router::new().route(
            "/a2a",
            axum_post(move |body: Bytes| {
                let slot = Arc::clone(&slot_clone);
                async move {
                    let v: Value = serde_json::from_slice(&body).unwrap();
                    if v["method"] == "message/stream" {
                        let rx = slot.lock().take().unwrap();
                        let stream = futures::stream::unfold(rx, |mut rx| async move {
                            rx.recv().await.map(|item| (item, rx))
                        });
                        let mut resp = (StatusCode::OK, Body::from_stream(stream)).into_response();
                        resp.headers_mut().insert(
                            header::CONTENT_TYPE,
                            HeaderValue::from_static("text/event-stream"),
                        );
                        resp
                    } else {
                        let payload = json!({
                            "jsonrpc": "2.0",
                            "id": v["id"],
                            "result": { "parts": [{ "text": "ok" }] }
                        });
                        let mut resp = (StatusCode::OK, axum::Json(payload)).into_response();
                        resp.headers_mut().insert(
                            header::CONTENT_TYPE,
                            HeaderValue::from_static("application/json"),
                        );
                        resp
                    }
                }
            }),
        );
        let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(upstream_listener, upstream_app).await;
        });

        let (metrics, exporter) = test_metrics();
        let routes = RouteTable::from_toml_str("[routes.\"dummy\"]\nlegs = []").unwrap();
        let catalog = Catalog::build(
            &HashMap::new(),
            &routes.referenced_providers(),
            Duration::from_secs(5),
        )
        .unwrap();
        let store = Arc::new(InMemoryLedger::default());
        let ledger = LedgerHandle::spawn_with_metrics(
            store.clone() as Arc<dyn LedgerStore>,
            64,
            metrics.clone(),
        );
        let quota_policy = crate::quotas::QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "a2a-disc-rpm"
            scope_by = "tenant"
            surfaces = ["a2a"]
            tenants = ["disc-tenant"]
            requests_per_minute = 1
            burst_requests = 1

            [[quotas]]
            name = "a2a-agent-conc"
            scope_by = "tenant"
            surfaces = ["a2a"]
            tenants = ["stream-tenant"]
            a2a_agents = ["ghg"]
            max_concurrent = 1

            [[quotas]]
            name = "a2a-unary-rpm"
            scope_by = "tenant"
            surfaces = ["a2a"]
            tenants = ["unary-tenant"]
            a2a_agents = ["ghg"]
            requests_per_minute = 1
            burst_requests = 1
            "#,
        )
        .unwrap();
        let gw = Arc::new(
            Gateway::builder()
                .routes(routes)
                .catalog(catalog)
                .pricing(PricingTable::default())
                .ledger(ledger)
                .quota_policy(quota_policy)
                .metrics(metrics)
                .build()
                .unwrap(),
        );

        let a2a_reg = Arc::new(A2aRegistry::new());
        let endpoint_url = format!("http://{upstream_addr}/a2a");
        assert!(a2a_reg.try_register(synapse_a2a::A2aRegistration {
            id: "ghg".into(),
            name: "GHG Agent".into(),
            description: "GHG Agent".into(),
            endpoint_url: endpoint_url.clone(),
            card_url: format!("{endpoint_url}/.well-known/agent-card.json"),
            tags: Vec::new(),
            card: json!({
                "name": "GHG Agent",
                "description": "GHG Agent",
                "url": endpoint_url,
                "version": "1.0.0",
                "skills": []
            }),
            ttl: None,
            policy: None,
            requires_approval: false,
        }));

        let (app, _) = crate::server::apps(gw, a2a_reg, false);

        // 1. Discovery enforces `a2a-disc-rpm`: 1st 200 OK, 2nd 429 + Retry-After!
        let d1 = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/.well-known/a2a-agent-catalog.json")
                    .header("x-synapse-tenant", "disc-tenant")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(d1.status(), StatusCode::OK);

        let d2 = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/a2a/agents/ghg/.well-known/agent-card.json")
                    .header("x-synapse-tenant", "disc-tenant")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(d2.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(d2.headers().contains_key(header::RETRY_AFTER));
        assert_eq!(d2.headers()["x-synapse-quota-policy"], "a2a-disc-rpm");

        // 2. Unary POST /a2a/agents/ghg enforces `a2a-unary-rpm`: 2nd call -> 429 JSON-RPC -32004 + ledger `rate_limited`.
        let u1 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/a2a/agents/ghg")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "unary-tenant")
                    .body(Body::from(
                        json!({"jsonrpc": "2.0", "id": 7, "method": "message/send", "params": {}})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(u1.status(), StatusCode::OK);

        let u2 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/a2a/agents/ghg")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "unary-tenant")
                    .body(Body::from(
                        json!({"jsonrpc": "2.0", "id": 8, "method": "message/send", "params": {}})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(u2.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(u2.headers().contains_key(header::RETRY_AFTER));
        assert_eq!(u2.headers()["x-synapse-quota-policy"], "a2a-unary-rpm");
        let u2_bytes = u2.into_body().collect().await.unwrap().to_bytes();
        let u2_json: Value = serde_json::from_slice(&u2_bytes).unwrap();
        assert_eq!(u2_json["jsonrpc"], "2.0");
        assert_eq!(u2_json["id"], 8);
        assert_eq!(u2_json["error"]["code"], -32004);
        assert!(u2_json["error"]["message"]
            .as_str()
            .unwrap()
            .starts_with("quota exceeded: "));

        // 3. Streaming SSE holds `max_concurrent = 1` inside `A2aStreamFinalizer` until stream closes!
        let mut sse_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/a2a/agents/ghg")
                    .header("content-type", "application/json")
                    .header("accept", "text/event-stream")
                    .header("x-synapse-tenant", "stream-tenant")
                    .body(Body::from(
                        json!({"jsonrpc": "2.0", "id": 10, "method": "message/stream", "params": {}})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sse_resp.status(), StatusCode::OK);
        sse_tx
            .send(Ok(Bytes::from(
                "data: {\"jsonrpc\":\"2.0\",\"id\":10,\"result\":{}}\n\n",
            )))
            .await
            .unwrap();
        let first_frame = sse_resp.body_mut().frame().await.unwrap().unwrap();
        assert!(first_frame.is_data());

        // While `sse_resp` is still open, a concurrent request for `stream-tenant` gets 429 -32004!
        let conc_rejected = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/a2a/agents/ghg")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "stream-tenant")
                    .body(Body::from(
                        json!({"jsonrpc": "2.0", "id": 11, "method": "message/send", "params": {}})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(conc_rejected.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            conc_rejected.headers()["x-synapse-quota-policy"],
            "a2a-agent-conc"
        );

        // Close SSE stream and drain -> releases `max_concurrent = 1`, allowing next call!
        drop(sse_tx);
        let _ = sse_resp.into_body().collect().await.unwrap();

        let after_release = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/a2a/agents/ghg")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "stream-tenant")
                    .body(Body::from(
                        json!({"jsonrpc": "2.0", "id": 12, "method": "message/send", "params": {}})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(after_release.status(), StatusCode::OK);

        for _ in 0..100 {
            if store.entries().len() >= 5 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let rows = store.entries();
        assert!(
            rows.iter()
                .any(|r| r.op == "a2a_call" && r.status == "rate_limited"),
            "expected a2a_call rate_limited ledger row in {rows:?}"
        );

        let prom = scrape(&exporter);
        assert!(
            prom.contains(
                r#"synapse_a2a_requests_total{agent="ghg",method="message/send",mode="unary",outcome="rate_limited"}"#
            ),
            "{prom}"
        );
    }

    #[tokio::test]
    async fn a2a_proxy_propagates_child_w3c_headers_and_holds_sse_span_until_done() {
        use std::collections::HashMap;

        use http_body_util::BodyExt as _;
        use opentelemetry::trace::{SpanKind, Status};
        use opentelemetry::{KeyValue, Value as OtelValue};
        use tower::ServiceExt as _;

        use crate::ledger::{InMemoryLedger, LedgerHandle, LedgerStore};
        use crate::pricing::PricingTable;
        use crate::providers::Catalog;
        use crate::routing::table::RouteTable;
        use crate::telemetry::test_tracer;
        use crate::trace_ctx::{TRACEPARENT_HEADER, TRACESTATE_HEADER, X_TRACE_ID_HEADER};

        let captured_headers: Arc<parking_lot::Mutex<Vec<HeaderMap>>> =
            Arc::new(parking_lot::Mutex::new(Vec::new()));
        let (sse_tx, sse_rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(4);
        let sse_rx_slot = Arc::new(parking_lot::Mutex::new(Some(sse_rx)));

        let cap = Arc::clone(&captured_headers);
        let slot = Arc::clone(&sse_rx_slot);
        let upstream_app = Router::new().route(
            "/a2a",
            post(move |headers: HeaderMap, body: Bytes| {
                let cap = Arc::clone(&cap);
                let slot = Arc::clone(&slot);
                async move {
                    cap.lock().push(headers);
                    let parsed: Value = serde_json::from_slice(&body).unwrap_or_default();
                    if parsed["method"] == "message/stream" {
                        let rx = slot.lock().take().unwrap();
                        let stream = futures::stream::unfold(rx, |mut rx| async move {
                            rx.recv().await.map(|item| (item, rx))
                        });
                        let mut resp = (StatusCode::OK, Body::from_stream(stream)).into_response();
                        resp.headers_mut().insert(
                            header::CONTENT_TYPE,
                            HeaderValue::from_static("text/event-stream"),
                        );
                        resp
                    } else {
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "application/json")],
                            json!({ "jsonrpc": "2.0", "id": parsed["id"], "result": { "ok": true } })
                                .to_string(),
                        )
                            .into_response()
                    }
                }
            }),
        );
        let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(upstream_listener, upstream_app).await;
        });

        let (tracer, collector) = test_tracer();
        let routes = RouteTable::from_toml_str("[routes.\"d\"]\nlegs = []").unwrap();
        let catalog = Catalog::build(
            &HashMap::new(),
            &routes.referenced_providers(),
            Duration::from_secs(2),
        )
        .unwrap();
        let store = Arc::new(InMemoryLedger::default());
        let ledger = LedgerHandle::spawn(store as Arc<dyn LedgerStore>, 32);
        let gw = Arc::new(
            Gateway::builder()
                .routes(routes)
                .catalog(catalog)
                .pricing(PricingTable::default())
                .ledger(ledger)
                .tracer(tracer)
                .build()
                .unwrap(),
        );

        let a2a_reg = Arc::new(A2aRegistry::new());
        let endpoint_url = format!("http://{upstream_addr}/a2a");
        assert!(a2a_reg.try_register(synapse_a2a::A2aRegistration {
            id: "ghg".into(),
            name: "GHG Agent".into(),
            description: "GHG Agent".into(),
            endpoint_url: endpoint_url.clone(),
            card_url: format!("{endpoint_url}/.well-known/agent-card.json"),
            tags: Vec::new(),
            card: json!({
                "name": "GHG Agent",
                "description": "GHG Agent",
                "url": endpoint_url,
                "version": "1.0.0",
                "skills": []
            }),
            ttl: None,
            policy: None,
            requires_approval: false,
        }));

        let (app, _) = crate::server::apps(gw, a2a_reg, false);

        // 1. Unary call
        let unary_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/a2a/agents/ghg")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "acme-a2a")
                    .header(
                        TRACEPARENT_HEADER,
                        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                    )
                    .header(TRACESTATE_HEADER, "vendor=acme")
                    .body(Body::from(
                        json!({"jsonrpc": "2.0", "id": 1, "method": "message/send", "params": {}})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unary_resp.status(), StatusCode::OK);
        assert_eq!(
            unary_resp.headers()[X_TRACE_ID_HEADER],
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        let _ = unary_resp.into_body().collect().await.unwrap();

        let spans_after_unary = collector.exported_spans();
        let unary_srv = spans_after_unary
            .iter()
            .find(|s| s.name == "HTTP POST /a2a/agents/{id}")
            .expect("missing HTTP Server span for unary A2A");
        let unary_inv = spans_after_unary
            .iter()
            .find(|s| s.name == "a2a.invoke")
            .expect("missing a2a.invoke span");
        assert_eq!(unary_inv.parent_span_id, unary_srv.span_context.span_id());
        assert_eq!(unary_inv.span_kind, SpanKind::Client);
        assert_eq!(unary_inv.status, Status::Ok);
        assert!(unary_inv
            .attributes
            .contains(&KeyValue::new("a2a.agent_id", OtelValue::from("ghg"))));
        assert!(unary_inv.attributes.contains(&KeyValue::new(
            "a2a.method",
            OtelValue::from("message/send")
        )));
        assert!(unary_inv.attributes.contains(&KeyValue::new(
            "synapse.tenant",
            OtelValue::from("acme-a2a")
        )));
        assert_eq!(
            captured_headers.lock()[0][TRACEPARENT_HEADER],
            format!(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-{:016x}-01",
                unary_inv.span_context.span_id()
            )
        );
        assert_eq!(captured_headers.lock()[0][TRACESTATE_HEADER], "vendor=acme");

        // 2. Streaming SSE call: both `a2a.invoke` and `HTTP POST /a2a/agents/{id}` stay open mid-stream!
        collector.clear();
        let mut sse_resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/a2a/agents/ghg")
                    .header("content-type", "application/json")
                    .header("accept", "text/event-stream")
                    .header("x-synapse-tenant", "acme-a2a")
                    .header(
                        TRACEPARENT_HEADER,
                        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                    )
                    .body(Body::from(
                        json!({"jsonrpc": "2.0", "id": 2, "method": "message/stream", "params": {}})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sse_resp.status(), StatusCode::OK);
        assert_eq!(
            sse_resp.headers()[X_TRACE_ID_HEADER],
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        sse_tx
            .send(Ok(Bytes::from(
                "data: {\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"chunk\":1}}\n\n",
            )))
            .await
            .unwrap();
        let _ = sse_resp.body_mut().frame().await.unwrap().unwrap();
        assert!(
            collector.exported_spans().is_empty(),
            "SSE spans must remain open mid-stream!"
        );

        drop(sse_tx);
        let _ = sse_resp.into_body().collect().await.unwrap();

        let sse_spans = collector.exported_spans();
        assert_eq!(
            sse_spans.len(),
            2,
            "expected 2 closed SSE spans: {sse_spans:?}"
        );
        assert_eq!(sse_spans[0].name, "a2a.invoke");
        assert_eq!(sse_spans[1].name, "HTTP POST /a2a/agents/{id}");
        assert_eq!(
            sse_spans[0].parent_span_id,
            sse_spans[1].span_context.span_id()
        );
    }
}
