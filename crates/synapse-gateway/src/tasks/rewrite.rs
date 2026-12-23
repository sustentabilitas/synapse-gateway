//! The task-id rewriting pass (spec §5.6).
//!
//! Synapse mints its own task id (`TaskBroker::create`, Task 5) and remembers
//! the upstream agent's own id as `upstream_task_id`. Synapse's id is the only
//! one a client ever sees; the upstream id is the only one the agent ever
//! sees. This module is the translation layer between the two, in both
//! directions:
//!
//! - [`rewrite_outbound`] replaces the upstream id with the Synapse id
//!   wherever it appears in a brokered response's envelope, so the upstream
//!   agent's private identifier never reaches the client.
//! - [`rewrite_inbound`] replaces the Synapse id a client sends back (in a
//!   `message/send` answering a Question, or a `tasks/get` / `tasks/cancel`
//!   call) with the upstream id the agent actually recognizes, so dispatch
//!   doesn't 404 against an id the agent has never seen.
//! - [`extract_upstream_task_id`] reads the upstream id out of a raw,
//!   not-yet-rewritten response envelope, for the caller to learn and persist
//!   on first contact.
//!
//! This is a separate, **unconditional** pass, run on every brokered response
//! and every SSE frame regardless of guard policy — not a rider on the guard
//! output traversal in `guard/leaves.rs`. `A2A_ENVELOPE_KEYS`
//! (`guard/leaves.rs:187`) deliberately excludes `id`, `contextId` and
//! `taskId` from text scanning so protocol identifiers are never mistaken for
//! prompt text; output screening in `a2a_proxy.rs` also only runs when the
//! agent's policy has output scanners, so an agent with no output policy
//! would never be traversed at all. This module walks envelope *keys* only —
//! `id`, `taskId` / `task_id`, and the nested locations spelled out below —
//! and never touches message text, by construction: it only ever reads or
//! writes values under those specific key names.
//!
//! Nothing here depends on `tasks-sqlite` or `tasks-postgres`; this module
//! compiles and is exercised the same way under
//! `cargo build -p synapse-gateway --no-default-features`.
//!
//! ## A deliberate signature choice
//!
//! The task brief for this pass describes `rewrite_inbound` as taking
//! `upstream_id: &str`. That can't be the whole story: spec §5.6 requires that
//! an id Synapse never brokered (an agent-minted id, or one from before tasks
//! were enabled) pass through untouched as
//! [`RewriteOutcome::PassedThrough`] — and the only way to exercise that
//! path as a call *into this function* is for the "no known upstream id"
//! case to be representable as an argument. So `rewrite_inbound` takes
//! `upstream_id: Option<&str>`: the caller (Task 7) looks up the Synapse id
//! found in the request against the task store first; `None` on a lookup
//! miss, `Some(id)` on a hit. This mirrors `rewrite_outbound`'s own
//! `Option<&str>` parameter and keeps the "unknown id" decision entirely in
//! the caller's lookup, not guessed at in here.

use serde_json::{Map, Value};

/// Keys an *outbound* envelope carries a task id under: `id` for the v0.3 flat
/// `Task` result, `taskId` / `task_id` for the flat `TaskStatusUpdateEvent` /
/// `TaskArtifactUpdateEvent` shapes and their nested occurrences.
const OUTBOUND_TASK_ID_KEYS: &[&str] = &["id", "taskId", "task_id"];

/// Keys an *inbound* `params` object carries a task id under. Deliberately
/// excludes `id`: on the request side that key names the JSON-RPC call id,
/// not the A2A task.
const INBOUND_TASK_ID_KEYS: &[&str] = &["taskId", "task_id"];

/// Wrapper keys whose payload is itself an envelope worth walking into one
/// level down — the v1.0 `statusUpdate` / `status_update` and `artifactUpdate`
/// / `artifact_update` wrappers, plus `task` / `tasks`, matching the same
/// shapes `guard/leaves.rs`'s `a2a_payload_leaves` already discriminates for
/// its own (text) traversal.
const WRAPPER_KEYS: &[&str] = &[
    "task",
    "tasks",
    "statusUpdate",
    "status_update",
    "artifactUpdate",
    "artifact_update",
];

/// Outcome of attempting to translate an inbound task id (spec §5.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RewriteOutcome {
    /// A Synapse id present in `params` was found and replaced with the
    /// upstream id the caller looked up for it.
    Translated,
    /// Nothing was rewritten — either `params` carried no task id in a known
    /// location, or the caller found no upstream mapping for the id it saw
    /// (an id Synapse never brokered). `params` is left byte-for-byte as it
    /// was handed in.
    PassedThrough,
}

/// Replaces every occurrence of `upstream_id` under an envelope's task-id keys
/// with `synapse_id`, across the v0.3 flat `Task` result (`result.id`), the
/// flat `TaskStatusUpdateEvent` / `TaskArtifactUpdateEvent` shapes
/// (`taskId` at the top level), and the v1.0 `statusUpdate` / `artifactUpdate`
/// wrappers (`taskId` one level down) — plus the nested `status.message` and
/// `artifact` / `artifacts[*]` locations where the same id can recur.
///
/// A `None` `upstream_id` (not yet learned — see [`extract_upstream_task_id`])
/// is a no-op: there is nothing yet to find and replace. A bare `Message`
/// result with no task id anywhere is also a no-op, by construction — this
/// function only ever replaces a value that already equals `upstream_id`; it
/// never invents or inserts an id.
pub fn rewrite_outbound(result: &mut Value, synapse_id: &str, upstream_id: Option<&str>) {
    upstream_id
        .into_iter()
        .for_each(|upstream_id| walk_outbound(result, upstream_id, synapse_id));
}

fn walk_outbound(value: &mut Value, from: &str, to: &str) {
    let Some(obj) = value.as_object_mut() else {
        return;
    };

    replace_matching_at(obj, OUTBOUND_TASK_ID_KEYS, from, to);

    values_for_keys(obj, WRAPPER_KEYS)
        .into_iter()
        .flat_map(items_mut)
        .for_each(|v| walk_outbound(v, from, to));

    obj.get_mut("status")
        .and_then(Value::as_object_mut)
        .and_then(|status| status.get_mut("message"))
        .into_iter()
        .for_each(|message| walk_outbound(message, from, to));

    obj.get_mut("artifact")
        .into_iter()
        .for_each(|artifact| walk_outbound(artifact, from, to));

    obj.get_mut("artifacts")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
        .for_each(|artifact| walk_outbound(artifact, from, to));
}

/// The values stored under `keys`, found in a single mutable pass over `obj`
/// so the borrow checker sees one iteration yielding disjoint `&mut Value`s,
/// rather than several independent `get_mut` calls whose borrows would
/// otherwise have to overlap.
fn values_for_keys<'a>(obj: &'a mut Map<String, Value>, keys: &[&str]) -> Vec<&'a mut Value> {
    obj.iter_mut()
        .filter(|(k, _)| keys.contains(&k.as_str()))
        .map(|(_, v)| v)
        .collect()
}

fn replace_matching_at(obj: &mut Map<String, Value>, keys: &[&str], from: &str, to: &str) {
    values_for_keys(obj, keys)
        .into_iter()
        .for_each(|v| replace_if_matches(v, from, to));
}

fn replace_if_matches(v: &mut Value, from: &str, to: &str) {
    match v {
        Value::String(s) if s == from => *s = to.to_string(),
        _ => {}
    }
}

/// A wrapper payload is either a single object (`statusUpdate`) or an array of
/// them (`tasks`); either way it's a sequence of envelopes to walk.
fn items_mut(v: &mut Value) -> Box<dyn Iterator<Item = &mut Value> + '_> {
    match v {
        Value::Array(items) => Box::new(items.iter_mut()),
        Value::Object(_) => Box::new(std::iter::once(v)),
        _ => Box::new(std::iter::empty()),
    }
}

/// Reads the upstream task id out of a raw response envelope, before any
/// rewriting — the id the upstream agent minted, for the caller to learn and
/// persist as `upstream_task_id` on first contact. Checks the same top-level
/// and one-level-wrapped locations [`rewrite_outbound`] rewrites, in the same
/// order: `id` / `taskId` / `task_id` at the top, then one level into any
/// `task` / `tasks` / `statusUpdate` / `status_update` / `artifactUpdate` /
/// `artifact_update` wrapper. Returns `None` for a bare `Message` result or
/// anything else with no task id in a known location.
pub fn extract_upstream_task_id(result: &Value) -> Option<String> {
    let obj = result.as_object()?;

    OUTBOUND_TASK_ID_KEYS
        .iter()
        .find_map(|key| obj.get(*key))
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| {
            WRAPPER_KEYS
                .iter()
                .filter_map(|key| obj.get(*key))
                .flat_map(items)
                .find_map(extract_upstream_task_id)
        })
}

fn items(v: &Value) -> Box<dyn Iterator<Item = &Value> + '_> {
    match v {
        Value::Array(items) => Box::new(items.iter()),
        Value::Object(_) => Box::new(std::iter::once(v)),
        _ => Box::new(std::iter::empty()),
    }
}

/// Translates a Synapse task id a client sent back into the upstream id the
/// agent recognizes, at either shape the A2A JSON-RPC methods use it in:
/// `params.message.taskId` (`message/send`, answering a Question) or
/// `params.taskId` (`tasks/get`, `tasks/cancel`).
///
/// `upstream_id` is `None` when the caller's task-store lookup for the id it
/// saw in `params` found no mapping — an id Synapse never brokered (spec
/// §5.6: agent-minted, or predating tasks being enabled). That and "no task
/// id present at all" both pass `params` through byte-for-byte unchanged as
/// [`RewriteOutcome::PassedThrough`]; only an actual replacement reports
/// [`RewriteOutcome::Translated`].
pub fn rewrite_inbound(params: &mut Value, upstream_id: Option<&str>) -> RewriteOutcome {
    match upstream_id.filter(|id| set_inbound_task_id(params, id)) {
        Some(_) => RewriteOutcome::Translated,
        None => RewriteOutcome::PassedThrough,
    }
}

fn set_inbound_task_id(params: &mut Value, upstream_id: &str) -> bool {
    let Some(obj) = params.as_object_mut() else {
        return false;
    };

    let message_hit = obj
        .get_mut("message")
        .and_then(Value::as_object_mut)
        .is_some_and(|message| set_task_id_keys(message, upstream_id));

    let top_hit = set_task_id_keys(obj, upstream_id);

    message_hit || top_hit
}

fn set_task_id_keys(obj: &mut Map<String, Value>, upstream_id: &str) -> bool {
    let hits = values_for_keys(obj, INBOUND_TASK_ID_KEYS);
    let changed = !hits.is_empty();
    hits.into_iter()
        .for_each(|v| *v = Value::String(upstream_id.to_string()));
    changed
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rewrites_task_id_on_unary_task_result() {
        let mut result = json!({
            "id": "upstream-123",
            "contextId": "ctx-1",
            "status": { "state": "completed" },
            "kind": "task",
        });

        rewrite_outbound(&mut result, "synapse-abc", Some("upstream-123"));

        assert_eq!(result["id"], json!("synapse-abc"));
        assert_eq!(result["contextId"], json!("ctx-1"));
    }

    #[test]
    fn rewrites_task_id_in_status_and_artifact_update_frames() {
        // v0.3 flat `TaskStatusUpdateEvent`.
        let mut flat_status = json!({
            "kind": "status-update",
            "taskId": "upstream-123",
            "status": { "state": "working" },
        });
        rewrite_outbound(&mut flat_status, "synapse-abc", Some("upstream-123"));
        assert_eq!(flat_status["taskId"], json!("synapse-abc"));

        // v1.0 `statusUpdate` wrapper (camelCase).
        let mut wrapped_status = json!({
            "statusUpdate": { "taskId": "upstream-123", "status": { "state": "working" } },
        });
        rewrite_outbound(&mut wrapped_status, "synapse-abc", Some("upstream-123"));
        assert_eq!(
            wrapped_status["statusUpdate"]["taskId"],
            json!("synapse-abc")
        );

        // v1.0 `status_update` wrapper (snake_case).
        let mut wrapped_status_snake = json!({
            "status_update": { "taskId": "upstream-123", "status": { "state": "working" } },
        });
        rewrite_outbound(
            &mut wrapped_status_snake,
            "synapse-abc",
            Some("upstream-123"),
        );
        assert_eq!(
            wrapped_status_snake["status_update"]["taskId"],
            json!("synapse-abc")
        );

        // v0.3 flat `TaskArtifactUpdateEvent` — message text in the artifact's
        // parts must survive untouched, proving the pass walks keys, not text.
        let mut flat_artifact = json!({
            "kind": "artifact-update",
            "taskId": "upstream-123",
            "artifact": { "parts": [{ "kind": "text", "text": "chunk" }] },
        });
        rewrite_outbound(&mut flat_artifact, "synapse-abc", Some("upstream-123"));
        assert_eq!(flat_artifact["taskId"], json!("synapse-abc"));
        assert_eq!(
            flat_artifact["artifact"]["parts"][0]["text"],
            json!("chunk")
        );

        // v1.0 `artifactUpdate` wrapper (camelCase).
        let mut wrapped_artifact = json!({
            "artifactUpdate": {
                "taskId": "upstream-123",
                "artifact": { "parts": [{ "kind": "text", "text": "chunk" }] },
            },
        });
        rewrite_outbound(&mut wrapped_artifact, "synapse-abc", Some("upstream-123"));
        assert_eq!(
            wrapped_artifact["artifactUpdate"]["taskId"],
            json!("synapse-abc")
        );

        // v1.0 `artifact_update` wrapper (snake_case).
        let mut wrapped_artifact_snake = json!({
            "artifact_update": {
                "taskId": "upstream-123",
                "artifact": { "parts": [{ "kind": "text", "text": "chunk" }] },
            },
        });
        rewrite_outbound(
            &mut wrapped_artifact_snake,
            "synapse-abc",
            Some("upstream-123"),
        );
        assert_eq!(
            wrapped_artifact_snake["artifact_update"]["taskId"],
            json!("synapse-abc")
        );
    }

    #[test]
    fn leaves_message_results_without_a_task_id_untouched() {
        let mut message = json!({
            "role": "agent",
            "parts": [{ "kind": "text", "text": "hello" }],
            "kind": "message",
        });
        let before = message.clone();

        rewrite_outbound(&mut message, "synapse-abc", Some("upstream-123"));

        assert_eq!(message, before);
        assert!(message.get("id").is_none());
        assert!(message.get("taskId").is_none());
    }

    #[test]
    fn rewrites_inbound_task_id_from_synapse_to_upstream() {
        let mut send_params = json!({
            "message": {
                "role": "user",
                "taskId": "synapse-abc",
                "parts": [{ "kind": "text", "text": "the answer" }],
            },
        });
        let outcome = rewrite_inbound(&mut send_params, Some("upstream-123"));
        assert_eq!(outcome, RewriteOutcome::Translated);
        assert_eq!(send_params["message"]["taskId"], json!("upstream-123"));
        assert_eq!(
            send_params["message"]["parts"][0]["text"],
            json!("the answer")
        );

        let mut get_params = json!({ "taskId": "synapse-abc" });
        let outcome = rewrite_inbound(&mut get_params, Some("upstream-123"));
        assert_eq!(outcome, RewriteOutcome::Translated);
        assert_eq!(get_params["taskId"], json!("upstream-123"));
    }

    #[test]
    fn inbound_task_id_with_no_known_upstream_passes_through_untouched() {
        let mut params = json!({ "taskId": "agent-minted-id" });
        let before = params.clone();

        let outcome = rewrite_inbound(&mut params, None);

        assert_eq!(outcome, RewriteOutcome::PassedThrough);
        assert_eq!(params, before);
    }
}
