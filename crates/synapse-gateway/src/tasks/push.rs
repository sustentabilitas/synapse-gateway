//! `tasks/pushNotificationConfig/*` — the four JSON-RPC methods that let a
//! caller register, inspect and remove a webhook subscription for a task's
//! outcome (spec §5.8). Handled entirely by the gateway, by a `match` added
//! beside `a2a_proxy.rs`'s existing `STREAMING_METHODS` handling, and never
//! forwarded upstream: Synapse owns this state because Synapse owns the
//! task record it is keyed against — there is nothing upstream to forward
//! to. Delivery itself (the signed JWT, SSRF allowlisting, retry) is Task
//! 9's scope; this module only stores what a caller asked to be told about.
//!
//! Unconditional, like `machine` and `rewrite`: this module depends only on
//! `synapse_task_store`'s types, `serde_json`, and `crate::error` /
//! `crate::tasks::machine` / `crate::tasks::rewrite` — all unconditional
//! dependencies of this crate — so it stays compiled in under
//! `--no-default-features` the same way `TaskBroker::create` does.

use serde_json::{json, Value};
use synapse_task_store::{EventFilter, PushConfig, TaskStoreError};

use crate::error::GatewayError;
use crate::tasks::machine::TaskBroker;
use crate::tasks::rewrite::INBOUND_TOP_LEVEL_TASK_ID_KEYS;

/// The four JSON-RPC methods this module handles — the gateway-owned
/// counterpart to `a2a_proxy.rs`'s `STREAMING_METHODS`, for its dispatch to
/// check a method name against before ever considering an upstream call.
pub const PUSH_CONFIG_METHODS: &[&str] = &[
    "tasks/pushNotificationConfig/set",
    "tasks/pushNotificationConfig/get",
    "tasks/pushNotificationConfig/list",
    "tasks/pushNotificationConfig/delete",
];

/// Dispatches one of [`PUSH_CONFIG_METHODS`] to its handler and returns the
/// JSON-RPC `result` value for the caller to wrap in an envelope. Never
/// touches the network: every arm below is a store round trip through
/// `broker`.
pub async fn handle_push_config_method(
    broker: &TaskBroker,
    method: &str,
    params: &Value,
) -> Result<Value, GatewayError> {
    match method {
        "tasks/pushNotificationConfig/set" => set(broker, params).await,
        "tasks/pushNotificationConfig/get" => get(broker, params).await,
        "tasks/pushNotificationConfig/list" => list(broker, params).await,
        "tasks/pushNotificationConfig/delete" => delete(broker, params).await,
        other => Err(GatewayError::BadRequest(format!(
            "'{other}' is not a tasks/pushNotificationConfig method"
        ))),
    }
}

/// The task id a caller sent us, at the same top-level keys (`id`, `taskId`,
/// `task_id`) `a2a_proxy.rs`'s own `extract_request_task_id` accepts for
/// `tasks/get`/`tasks/cancel`. Reads `INBOUND_TOP_LEVEL_TASK_ID_KEYS`
/// directly rather than duplicating the key list, for the same reason that
/// function does: a future change to the accepted keys must not be able to
/// desync the two call sites silently. `pub(crate)` so `a2a_proxy.rs` can
/// reuse it when `task_broker` is `None` (ruling: a config call reaching
/// here with no broker configured still has no task to report, and the
/// error message should still name the id the caller asked about).
pub(crate) fn extract_task_id(params: &Value) -> Option<String> {
    params
        .as_object()
        .and_then(|obj| {
            INBOUND_TOP_LEVEL_TASK_ID_KEYS
                .iter()
                .find_map(|key| obj.get(*key))
        })
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn require_task_id(params: &Value, method: &str) -> Result<String, GatewayError> {
    extract_task_id(params).ok_or_else(|| {
        GatewayError::BadRequest(format!("{method} requires a task id ('id'/'taskId')"))
    })
}

fn require_config_id(params: &Value, method: &str) -> Result<String, GatewayError> {
    params
        .get("pushNotificationConfigId")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| {
            GatewayError::BadRequest(format!("{method} requires 'pushNotificationConfigId'"))
        })
}

/// Parses the `events` field of an inbound `pushNotificationConfig` payload,
/// falling back to [`EventFilter::default`] (terminal + input-required, no
/// notify) when the field is absent — the default lives in the type itself,
/// not here, so this is a fallback, not a second definition of it.
fn parse_events(payload: &Value) -> Result<EventFilter, GatewayError> {
    match payload.get("events") {
        None | Some(Value::Null) => Ok(EventFilter::default()),
        Some(raw) => serde_json::from_value(raw.clone())
            .map_err(|e| GatewayError::BadRequest(format!("invalid 'events': {e}"))),
    }
}

/// Maps a store error to the gateway-level error this module's callers see.
/// `TaskStoreError::NotFound` is the one case with protocol meaning here
/// (spec §5.8: a genuine not-found, not a pass-through case) — everything
/// else is an opaque backend failure, reported as a bad request rather than
/// invented structure the store never promised.
fn map_store_err(task_id: &str, err: TaskStoreError) -> GatewayError {
    match err {
        TaskStoreError::NotFound => GatewayError::TaskNotFound(task_id.to_string()),
        other => GatewayError::BadRequest(format!("task store error: {other}")),
    }
}

/// Renders one `PushConfig` back onto the wire as a `TaskPushNotificationConfig`
/// (A2A's own name for this pair): `taskId` plus a `pushNotificationConfig`
/// object carrying `id`, `url`, `token` and this gateway's own `events`
/// extension. The Rust field stays `auth_token` (per the standing ruling —
/// Task 1's three original `PushConfig` fields are kept, not renamed); only
/// the wire key is `token`, matching the A2A `PushNotificationConfig` shape.
fn render_config(task_id: &str, cfg: &PushConfig) -> Value {
    json!({
        "taskId": task_id,
        "pushNotificationConfig": {
            "id": cfg.config_id,
            "url": cfg.url,
            "token": cfg.auth_token,
            "events": cfg.events,
        }
    })
}

async fn set(broker: &TaskBroker, params: &Value) -> Result<Value, GatewayError> {
    let task_id = require_task_id(params, "tasks/pushNotificationConfig/set")?;
    let payload = params.get("pushNotificationConfig").ok_or_else(|| {
        GatewayError::BadRequest(
            "tasks/pushNotificationConfig/set requires 'pushNotificationConfig'".to_string(),
        )
    })?;
    let url = payload
        .get("url")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            GatewayError::BadRequest("pushNotificationConfig.url is required".to_string())
        })?
        .to_string();
    let config_id = payload
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let auth_token = payload
        .get("token")
        .and_then(Value::as_str)
        .map(str::to_string);
    let events = parse_events(payload)?;

    let cfg = PushConfig {
        config_id,
        url,
        auth_token,
        events,
    };
    broker
        .set_push_config(&task_id, &cfg)
        .await
        .map_err(|e| map_store_err(&task_id, e))?;
    Ok(render_config(&task_id, &cfg))
}

/// Per A2A, `get` with no matching config does not have a dedicated error. The spec
/// treats it as invalid input (not a capability gap) because it makes no distinction
/// between "config id doesn't exist" and "task has no configs yet". We return `-32602`
/// (invalid params) rather than:
///
/// - `-32001` (TaskNotFoundError): would falsely suggest the task is gone
/// - `-32003` (PushNotificationNotSupportedError): would falsely suggest the feature is not
///   supported, when it is — just nothing is registered yet.
///
/// The error message distinguishes the two sub-cases: an explicit `pushNotificationConfigId`
/// that fails to match is truly invalid, whereas `get` with no id against an empty list is
/// valid input with nothing configured.
async fn get(broker: &TaskBroker, params: &Value) -> Result<Value, GatewayError> {
    let task_id = require_task_id(params, "tasks/pushNotificationConfig/get")?;
    let requested_id = params
        .get("pushNotificationConfigId")
        .and_then(Value::as_str);

    let configs = broker
        .push_configs(&task_id)
        .await
        .map_err(|e| map_store_err(&task_id, e))?;
    let found = match requested_id {
        Some(id) => configs.iter().find(|cfg| cfg.config_id == id),
        None => configs.first(),
    }
    .ok_or_else(|| {
        let msg = match requested_id {
            Some(id) => format!(
                "push notification config '{id}' not found (invalid pushNotificationConfigId)"
            ),
            None => format!(
                "no push notification configs registered for task '{task_id}' (get requires at least one config)"
            ),
        };
        GatewayError::BadRequest(msg)
    })?;
    Ok(render_config(&task_id, found))
}

/// `tasks/pushNotificationConfig/list`'s result per A2A §3.1.9/§9.4.7
/// (`ListTaskPushNotificationConfigResponse`): an *object* carrying a
/// `configs` array, not a bare array — a conformant SDK deserializing a
/// bare array fails outright. `nextPageToken` is optional and its absence
/// means "no further pages", so a handful of per-task configs never need
/// pagination built for this to be conformant.
async fn list(broker: &TaskBroker, params: &Value) -> Result<Value, GatewayError> {
    let task_id = require_task_id(params, "tasks/pushNotificationConfig/list")?;
    let configs = broker
        .push_configs(&task_id)
        .await
        .map_err(|e| map_store_err(&task_id, e))?;
    Ok(json!({
        "configs": configs
            .iter()
            .map(|cfg| render_config(&task_id, cfg))
            .collect::<Vec<_>>(),
    }))
}

/// `tasks/pushNotificationConfig/delete`'s result per A2A §3.1.10/§9.4.8:
/// the spec calls this an implementation-specific confirmation, so any
/// value is technically legal, but `null` is the least surprising thing
/// for an SDK to receive and conveys nothing a successful JSON-RPC response
/// doesn't already convey. The store's own `bool` (existed vs. didn't) is
/// still the store's contract — see `TaskStore::delete_push_config` and the
/// conformance case — it is simply not echoed onto the wire here.
async fn delete(broker: &TaskBroker, params: &Value) -> Result<Value, GatewayError> {
    let task_id = require_task_id(params, "tasks/pushNotificationConfig/delete")?;
    let config_id = require_config_id(params, "tasks/pushNotificationConfig/delete")?;
    broker
        .delete_push_config(&task_id, &config_id)
        .await
        .map_err(|e| map_store_err(&task_id, e))?;
    Ok(Value::Null)
}
