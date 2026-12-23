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
//!   call, at either A2A v1.0's `params.taskId` or v0.3's `params.id`) with
//!   the upstream id the agent actually recognizes, so dispatch doesn't 404
//!   against an id the agent has never seen.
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
//! ## Two deliberate signature choices
//!
//! The task brief for this pass describes `rewrite_inbound` as taking a
//! single `upstream_id: &str`. Two changes from that, both load-bearing:
//!
//! - `upstream_id` is `Option<&str>`, not `&str`: spec §5.6 requires that an
//!   id Synapse never brokered (an agent-minted id, or one from before tasks
//!   were enabled) pass through untouched as
//!   [`RewriteOutcome::PassedThrough`] — and the only way to exercise that
//!   path as a call *into this function* is for the "no known upstream id"
//!   case to be representable as an argument. So `rewrite_inbound` takes
//!   `upstream_id: Option<&str>`: the caller (Task 7) looks up the Synapse id
//!   found in the request against the task store first; `None` on a lookup
//!   miss, `Some(id)` on a hit. This mirrors `rewrite_outbound`'s own
//!   `Option<&str>` parameter and keeps the "unknown id" decision entirely in
//!   the caller's lookup, not guessed at in here.
//! - `rewrite_inbound` also takes the `synapse_id` it is translating *from*,
//!   symmetric with `rewrite_outbound`'s `(result, synapse_id, upstream_id)`.
//!   Without it, "whatever is under a task-id key, overwrite it" would treat
//!   a key's mere *presence* as grounds to translate — inventing a
//!   translation for a non-string or unrelated value, and clobbering an
//!   unrelated top-level `taskId` alongside a correctly-matching
//!   `message.taskId` in the same `params`. Taking `synapse_id` lets this
//!   function reuse [`replace_if_matches`]'s "only a value that already
//!   equals `from`" rule — the inbound mirror of the no-invention guarantee
//!   [`rewrite_outbound`] upholds outbound. Callers must pass the exact
//!   `synapse_id` they resolved `upstream_id` from; this function trusts that
//!   contract rather than re-deriving it.

use serde_json::{Map, Value};

/// Keys an *outbound* envelope carries a task id under: `id` for the v0.3 flat
/// `Task` result, `taskId` / `task_id` for the flat `TaskStatusUpdateEvent` /
/// `TaskArtifactUpdateEvent` shapes and their nested occurrences.
const OUTBOUND_TASK_ID_KEYS: &[&str] = &["id", "taskId", "task_id"];

/// Keys an inbound `params.message` object carries a task id under (the
/// `message/send` shape, answering a Question). Deliberately excludes `id`:
/// a `Message` object's own id field is `messageId`, never `id`, so there is
/// no v0.3-style alias to accept here.
pub(crate) const INBOUND_MESSAGE_TASK_ID_KEYS: &[&str] = &["taskId", "task_id"];

/// Keys an inbound `params` object carries a task id under at its own top
/// level (the `tasks/get` / `tasks/cancel` shape). Includes `id`: A2A v0.3's
/// `TaskQueryParams` / `TaskIdParams` put the task id there, and this repo's
/// own `tests/a2a_proxy.rs` fixture sends exactly that shape —
/// `"params": {"id": "task-1"}` for `tasks/get`. Accepting it here is safe
/// only because it is scoped to `params`'s own top level, never
/// `params.message`: the JSON-RPC call id lives at the *request* top level,
/// outside `params` entirely, and `MessageSendParams` has no top-level `id`
/// field for this to collide with.
pub(crate) const INBOUND_TOP_LEVEL_TASK_ID_KEYS: &[&str] = &["taskId", "task_id", "id"];

/// Wrapper keys whose payload is itself an envelope worth walking into one
/// level down — the v1.0 `statusUpdate` / `status_update` and
/// `artifactUpdate` / `artifact_update` wrappers, the `message` wrapper,
/// `history[*]`, plus `task` / `tasks` — matching the same shapes
/// `guard/leaves.rs`'s `a2a_payload_leaves` discriminates for its own (text)
/// traversal (`leaves.rs:455-472`), so both [`rewrite_outbound`]'s walk and
/// [`extract_upstream_task_id`]'s lookup see the same shapes the guard does.
const WRAPPER_KEYS: &[&str] = &[
    "task",
    "tasks",
    "message",
    "history",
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
/// (`taskId` at the top level), the v1.0 `statusUpdate` / `artifactUpdate` /
/// `message` wrappers (`taskId` one level down) — plus the nested
/// `status.message`, `artifact` / `artifacts[*]` and `history[*]` locations
/// where the same id can recur.
///
/// A `None` `upstream_id` (not yet learned — see [`extract_upstream_task_id`])
/// is a no-op: there is nothing yet to find and replace. A bare `Message`
/// result with no task id anywhere is also a no-op, by construction — this
/// function only ever replaces a value that already equals `upstream_id`; it
/// never invents or inserts an id.
///
/// Returns whether anything was actually replaced, so a caller that only
/// needs a dirty bit (deciding whether to re-serialize a response body, say)
/// never has to clone the envelope — up to the 16 MiB unary body limit, and
/// a `tasks/get` response can carry full `artifacts` and `history` — just to
/// diff it against itself afterward.
pub fn rewrite_outbound(result: &mut Value, synapse_id: &str, upstream_id: Option<&str>) -> bool {
    upstream_id
        .map(|upstream_id| walk_outbound(result, upstream_id, synapse_id))
        .unwrap_or(false)
}

fn walk_outbound(value: &mut Value, from: &str, to: &str) -> bool {
    let Some(obj) = value.as_object_mut() else {
        return false;
    };

    let top = replace_matching_at(obj, OUTBOUND_TASK_ID_KEYS, from, to);

    // Deliberately `fold`, not `any`: every wrapper must be walked (for its
    // mutation) regardless of whether an earlier one already matched.
    #[allow(clippy::unnecessary_fold)]
    let wrappers = values_for_keys(obj, WRAPPER_KEYS)
        .into_iter()
        .flat_map(items_mut)
        .fold(false, |changed, v| walk_outbound(v, from, to) || changed);

    let status_message = obj
        .get_mut("status")
        .and_then(Value::as_object_mut)
        .and_then(|status| status.get_mut("message"))
        .map(|message| walk_outbound(message, from, to))
        .unwrap_or(false);

    let artifact = obj
        .get_mut("artifact")
        .map(|artifact| walk_outbound(artifact, from, to))
        .unwrap_or(false);

    #[allow(clippy::unnecessary_fold)]
    let artifacts = obj
        .get_mut("artifacts")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
        .fold(false, |changed, artifact| {
            walk_outbound(artifact, from, to) || changed
        });

    top || wrappers || status_message || artifact || artifacts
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

/// Replaces every value under `keys` that currently equals `from` with `to`,
/// reporting whether anything actually changed. Shared, in both directions,
/// by [`walk_outbound`] (outbound) and [`set_inbound_task_id`] (inbound) —
/// the "only a value that already equals `from`" rule is what keeps both
/// directions from inventing an id or clobbering an unrelated one.
fn replace_matching_at(obj: &mut Map<String, Value>, keys: &[&str], from: &str, to: &str) -> bool {
    // Deliberately `fold`, not `any`: `any` short-circuits on the first
    // match and would leave a later matching key's value unreplaced if more
    // than one of `keys` is present and matches `from` in the same object.
    #[allow(clippy::unnecessary_fold)]
    values_for_keys(obj, keys)
        .into_iter()
        .fold(false, |changed, v| {
            replace_if_matches(v, from, to) || changed
        })
}

fn replace_if_matches(v: &mut Value, from: &str, to: &str) -> bool {
    match v {
        Value::String(s) if s == from => {
            *s = to.to_string();
            true
        }
        _ => false,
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
/// order: `id` / `taskId` / `task_id` at the top (the first of those three
/// keys *whose value is actually a string*, not merely the first one
/// present — `{"id": 42, "taskId": "upstream-123"}` still yields
/// `"upstream-123"`), then one level into any `task` / `tasks` / `message` /
/// `history[*]` / `statusUpdate` / `status_update` / `artifactUpdate` /
/// `artifact_update` wrapper. Returns `None` for a bare `Message` result or
/// anything else with no task id in a known location.
pub fn extract_upstream_task_id(result: &Value) -> Option<String> {
    let obj = result.as_object()?;

    OUTBOUND_TASK_ID_KEYS
        .iter()
        .find_map(|key| obj.get(*key).and_then(Value::as_str))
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

/// Translates a Synapse task id a client sent back (`synapse_id`, the id the
/// caller found in `params` and looked up) into the upstream id the agent
/// recognizes, at any of the shapes the A2A JSON-RPC methods use it in:
/// `params.message.taskId` (`message/send`, answering a Question),
/// `params.taskId` (`tasks/get` / `tasks/cancel`, A2A v1.0), or `params.id`
/// (`tasks/get` / `tasks/cancel`, A2A v0.3's `TaskQueryParams` /
/// `TaskIdParams`).
///
/// `upstream_id` is `None` when the caller's task-store lookup for
/// `synapse_id` found no mapping — an id Synapse never brokered (spec §5.6:
/// agent-minted, or predating tasks being enabled). That and "no task id
/// present at all" both pass `params` through byte-for-byte unchanged as
/// [`RewriteOutcome::PassedThrough`]; only an actual replacement reports
/// [`RewriteOutcome::Translated`].
pub fn rewrite_inbound(
    params: &mut Value,
    synapse_id: &str,
    upstream_id: Option<&str>,
) -> RewriteOutcome {
    match upstream_id.filter(|id| set_inbound_task_id(params, synapse_id, id)) {
        Some(_) => RewriteOutcome::Translated,
        None => RewriteOutcome::PassedThrough,
    }
}

fn set_inbound_task_id(params: &mut Value, from: &str, to: &str) -> bool {
    let Some(obj) = params.as_object_mut() else {
        return false;
    };

    let message_hit = obj
        .get_mut("message")
        .and_then(Value::as_object_mut)
        .is_some_and(|message| {
            replace_matching_at(message, INBOUND_MESSAGE_TASK_ID_KEYS, from, to)
        });

    let top_hit = replace_matching_at(obj, INBOUND_TOP_LEVEL_TASK_ID_KEYS, from, to);

    message_hit || top_hit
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

        let rewrote = rewrite_outbound(&mut result, "synapse-abc", Some("upstream-123"));

        assert!(
            rewrote,
            "rewrite_outbound must report that it changed something"
        );
        assert_eq!(result["id"], json!("synapse-abc"));
        assert_eq!(result["contextId"], json!("ctx-1"));
    }

    /// `rewrite_outbound`'s returned dirty bit must be `false` whenever
    /// nothing actually matched — a caller (the A2A proxy) uses this to
    /// decide whether a response body needs re-serializing, and a `true`
    /// here with nothing changed would mean needless re-serialization on
    /// every brokered response.
    #[test]
    fn rewrite_outbound_reports_false_when_nothing_matches() {
        let mut no_match = json!({ "id": "upstream-999", "status": { "state": "working" } });
        assert!(!rewrite_outbound(
            &mut no_match,
            "synapse-abc",
            Some("upstream-123")
        ));

        let mut no_upstream_known = json!({ "id": "upstream-123" });
        assert!(!rewrite_outbound(
            &mut no_upstream_known,
            "synapse-abc",
            None
        ));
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

        // v0.3 flat `TaskArtifactUpdateEvent` — the artifact's part carries the
        // *same string* as the upstream task id being rewritten, so this only
        // passes if the walk genuinely never visits `text` (it isn't merely
        // that "chunk" happens not to equal "upstream-123").
        let mut flat_artifact = json!({
            "kind": "artifact-update",
            "taskId": "upstream-123",
            "artifact": { "parts": [{ "kind": "text", "text": "upstream-123" }] },
        });
        rewrite_outbound(&mut flat_artifact, "synapse-abc", Some("upstream-123"));
        assert_eq!(flat_artifact["taskId"], json!("synapse-abc"));
        assert_eq!(
            flat_artifact["artifact"]["parts"][0]["text"],
            json!("upstream-123")
        );

        // v1.0 `artifactUpdate` wrapper (camelCase), same text-safety check.
        let mut wrapped_artifact = json!({
            "artifactUpdate": {
                "taskId": "upstream-123",
                "artifact": { "parts": [{ "kind": "text", "text": "upstream-123" }] },
            },
        });
        rewrite_outbound(&mut wrapped_artifact, "synapse-abc", Some("upstream-123"));
        assert_eq!(
            wrapped_artifact["artifactUpdate"]["taskId"],
            json!("synapse-abc")
        );
        assert_eq!(
            wrapped_artifact["artifactUpdate"]["artifact"]["parts"][0]["text"],
            json!("upstream-123")
        );

        // v1.0 `artifact_update` wrapper (snake_case), same text-safety check.
        let mut wrapped_artifact_snake = json!({
            "artifact_update": {
                "taskId": "upstream-123",
                "artifact": { "parts": [{ "kind": "text", "text": "upstream-123" }] },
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
        assert_eq!(
            wrapped_artifact_snake["artifact_update"]["artifact"]["parts"][0]["text"],
            json!("upstream-123")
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

    /// Finding 1: the v1.0 `message` wrapper result (`{"message": {"taskId":
    /// ...}}`) must be both rewritten outbound and recognized by
    /// `extract_upstream_task_id`, exactly like `statusUpdate`/`artifactUpdate`.
    #[test]
    fn rewrites_and_extracts_task_id_through_message_wrapper_result() {
        let mut wrapped_message = json!({
            "message": { "role": "agent", "taskId": "upstream-123", "parts": [] },
        });

        assert_eq!(
            extract_upstream_task_id(&wrapped_message),
            Some("upstream-123".to_string())
        );

        rewrite_outbound(&mut wrapped_message, "synapse-abc", Some("upstream-123"));
        assert_eq!(wrapped_message["message"]["taskId"], json!("synapse-abc"));
    }

    /// Finding 5: exercises the `status.message`, `artifact`, `artifacts[*]`
    /// and `history[*]` descents together — every fixture in the suite above
    /// had `status: {"state": ...}` / `artifact: {"parts": ...}` with no
    /// nested task id, so these branches (and the array arm of `items_mut`)
    /// were previously dead in the test run despite being read as correct.
    #[test]
    fn rewrites_task_id_in_nested_status_message_artifact_and_history_locations() {
        let mut result = json!({
            "id": "upstream-123",
            "status": {
                "state": "completed",
                "message": { "role": "agent", "taskId": "upstream-123", "parts": [] },
            },
            "artifact": { "taskId": "upstream-123", "parts": [] },
            "artifacts": [
                { "taskId": "upstream-123", "parts": [] },
                { "taskId": "upstream-123", "parts": [] },
            ],
            "history": [
                { "role": "user", "taskId": "upstream-123", "parts": [] },
                { "role": "agent", "taskId": "upstream-123", "parts": [] },
            ],
        });

        rewrite_outbound(&mut result, "synapse-abc", Some("upstream-123"));

        assert_eq!(result["id"], json!("synapse-abc"));
        assert_eq!(result["status"]["message"]["taskId"], json!("synapse-abc"));
        assert_eq!(result["artifact"]["taskId"], json!("synapse-abc"));
        assert_eq!(result["artifacts"][0]["taskId"], json!("synapse-abc"));
        assert_eq!(result["artifacts"][1]["taskId"], json!("synapse-abc"));
        assert_eq!(result["history"][0]["taskId"], json!("synapse-abc"));
        assert_eq!(result["history"][1]["taskId"], json!("synapse-abc"));
    }

    /// Finding 5: `extract_upstream_task_id` itself had no direct test and
    /// none of the first mutation round touched it. Covers the flat `Task`
    /// (`id`), the flat update (`taskId`), a one-level wrapper, a bare
    /// `Message` (`None`), and the "fold in" fix — the first key present
    /// isn't necessarily the first key whose *value* is a string.
    #[test]
    fn extracts_upstream_task_id_across_known_result_shapes() {
        let flat_task = json!({ "id": "upstream-123", "kind": "task" });
        assert_eq!(
            extract_upstream_task_id(&flat_task),
            Some("upstream-123".to_string())
        );

        let flat_update = json!({ "kind": "status-update", "taskId": "upstream-456" });
        assert_eq!(
            extract_upstream_task_id(&flat_update),
            Some("upstream-456".to_string())
        );

        let wrapped = json!({ "statusUpdate": { "taskId": "upstream-789" } });
        assert_eq!(
            extract_upstream_task_id(&wrapped),
            Some("upstream-789".to_string())
        );

        let bare_message = json!({ "role": "agent", "parts": [], "kind": "message" });
        assert_eq!(extract_upstream_task_id(&bare_message), None);

        // `id` is present but not a string; `taskId` is the next key and is
        // one. The first-*present*-key reading would wrongly return `None`.
        let id_wrong_type = json!({ "id": 42, "taskId": "upstream-123" });
        assert_eq!(
            extract_upstream_task_id(&id_wrong_type),
            Some("upstream-123".to_string())
        );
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
        let outcome = rewrite_inbound(&mut send_params, "synapse-abc", Some("upstream-123"));
        assert_eq!(outcome, RewriteOutcome::Translated);
        assert_eq!(send_params["message"]["taskId"], json!("upstream-123"));
        assert_eq!(
            send_params["message"]["parts"][0]["text"],
            json!("the answer")
        );

        // A2A v1.0 `tasks/get` / `tasks/cancel` shape: `params.taskId`.
        let mut get_params = json!({ "taskId": "synapse-abc" });
        let outcome = rewrite_inbound(&mut get_params, "synapse-abc", Some("upstream-123"));
        assert_eq!(outcome, RewriteOutcome::Translated);
        assert_eq!(get_params["taskId"], json!("upstream-123"));

        // A2A v0.3 `TaskQueryParams` / `TaskIdParams` shape: `params.id` —
        // this repo's own `tests/a2a_proxy.rs` fixture sends exactly this for
        // `tasks/get` (Finding 2: a real v0.3 `tasks/get` was passing through
        // untranslated and dispatching Synapse's id to the agent).
        let mut v03_get_params = json!({ "id": "synapse-abc", "filter": "ignore-me" });
        let outcome = rewrite_inbound(&mut v03_get_params, "synapse-abc", Some("upstream-123"));
        assert_eq!(outcome, RewriteOutcome::Translated);
        assert_eq!(v03_get_params["id"], json!("upstream-123"));
        assert_eq!(v03_get_params["filter"], json!("ignore-me"));
    }

    /// Finding 3: a `taskId` that is present but is not the id the caller
    /// resolved (here: `null`, but equally an unrelated string) must not be
    /// overwritten and must not be reported as `Translated` — the inbound
    /// mirror of the outbound no-invention guarantee.
    #[test]
    fn inbound_task_id_present_but_not_matching_synapse_id_is_left_alone() {
        let mut params = json!({ "taskId": null });
        let before = params.clone();

        let outcome = rewrite_inbound(&mut params, "synapse-abc", Some("upstream-123"));

        assert_eq!(outcome, RewriteOutcome::PassedThrough);
        assert_eq!(params, before);
    }

    /// Finding 3: an unrelated top-level `taskId` must survive even when
    /// `message.taskId` correctly matches and gets translated — the previous
    /// blind-overwrite implementation clobbered both with the same value.
    #[test]
    fn inbound_rewrite_does_not_clobber_an_unrelated_top_level_task_id() {
        let mut params = json!({
            "taskId": "someone-elses-task",
            "message": { "role": "user", "taskId": "synapse-abc", "parts": [] },
        });

        let outcome = rewrite_inbound(&mut params, "synapse-abc", Some("upstream-123"));

        assert_eq!(outcome, RewriteOutcome::Translated);
        assert_eq!(params["message"]["taskId"], json!("upstream-123"));
        assert_eq!(params["taskId"], json!("someone-elses-task"));
    }

    #[test]
    fn inbound_task_id_with_no_known_upstream_passes_through_untouched() {
        let mut params = json!({ "taskId": "agent-minted-id" });
        let before = params.clone();

        let outcome = rewrite_inbound(&mut params, "agent-minted-id", None);

        assert_eq!(outcome, RewriteOutcome::PassedThrough);
        assert_eq!(params, before);
    }
}
