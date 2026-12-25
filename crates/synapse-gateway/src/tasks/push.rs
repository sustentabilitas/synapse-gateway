//! `tasks/pushNotificationConfig/*` — the four JSON-RPC methods that let a
//! caller register, inspect and remove a webhook subscription for a task's
//! outcome (spec §5.8). Handled entirely by the gateway, by a `match` added
//! beside `a2a_proxy.rs`'s existing `STREAMING_METHODS` handling, and never
//! forwarded upstream: Synapse owns this state because Synapse owns the
//! task record it is keyed against — there is nothing upstream to forward
//! to.
//!
//! Delivery (Task 9: the signed JWT, SSRF address checking, retry) lives in
//! this module too, but behind `#[cfg(feature = "server")]` — it needs
//! `synapse_identity::StsSigner` and a real `reqwest` HTTP client, neither of
//! which is available under `--no-default-features`. The four JSON-RPC
//! handlers below (`set`/`get`/`list`/`delete`) and the registration-time
//! address check `set` applies stay unconditional, like `machine` and
//! `rewrite`: this half of the module depends only on `synapse_task_store`'s
//! types, `serde_json`, `reqwest`'s unconditional `Url` parser, and
//! `crate::error` / `crate::tasks::machine` / `crate::tasks::rewrite` — all
//! unconditional dependencies of this crate — so it stays compiled in under
//! `--no-default-features` the same way `TaskBroker::create` does.
//!
//! The registration-time check (`validate_registration_target`) only parses
//! the URL's host as an IP literal and refuses it outright if it names a
//! private/loopback/link-local/unique-local address — it never resolves a
//! hostname. Both it and the delivery-time check honor
//! `SYNAPSE_TASKS_PUSH_ALLOWLIST` (`Config::tasks_push_allowlist`, parsed
//! and validated at boot in `config.rs`, reached here through
//! `TaskBroker::push_allowlist()`) against the *same* list, so a deployment
//! that genuinely needs an internal push target can actually register one —
//! an allowlist a caller cannot register against is useless for the one
//! thing it exists for. The delivery-time check is still the one that
//! matters per this plan's review focus: it re-resolves the host fresh on
//! *every* attempt, which is what actually defeats ordinary DNS TTL expiry
//! or deliberate rebinding between registration and delivery — the
//! registration-time check only ever sees the URL as written, once.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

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
///
/// `tenant`/`agent_id` are the *caller's own* — review round 2
/// (coordinator's ruling): every one of these four methods used to
/// resolve its task by id alone, with no check that it was ever brokered
/// under the caller's tenant/agent, the same class of gap as Finding 7
/// but worse for `set` specifically — it is a write. Registering a
/// config against another tenant's task id installs an
/// attacker-controlled webhook, and this gateway goes on to push that
/// task's own frames to it: an ongoing exfiltration channel, not a
/// one-time read of state. See [`require_scoped_task`].
pub async fn handle_push_config_method(
    broker: &TaskBroker,
    method: &str,
    tenant: &str,
    agent_id: &str,
    params: &Value,
) -> Result<Value, GatewayError> {
    match method {
        "tasks/pushNotificationConfig/set" => set(broker, tenant, agent_id, params).await,
        "tasks/pushNotificationConfig/get" => get(broker, tenant, agent_id, params).await,
        "tasks/pushNotificationConfig/list" => list(broker, tenant, agent_id, params).await,
        "tasks/pushNotificationConfig/delete" => delete(broker, tenant, agent_id, params).await,
        other => Err(GatewayError::BadRequest(format!(
            "'{other}' is not a tasks/pushNotificationConfig method"
        ))),
    }
}

/// Confirms `task_id` was actually brokered under `tenant`/`agent_id`
/// before any of `set`/`get`/`list`/`delete` act on it — looked up by id
/// alone otherwise, exactly the cross-tenant gap Finding 7 closed for
/// `tasks/get`/`resubscribe`. A mismatch (or a genuinely unknown id)
/// reports identically as [`GatewayError::TaskNotFound`] — never a
/// distinct error, so the response never confirms that the task exists
/// under someone else's tenant or agent.
async fn require_scoped_task(
    broker: &TaskBroker,
    tenant: &str,
    agent_id: &str,
    task_id: String,
) -> Result<String, GatewayError> {
    let scoped = broker
        .get(&task_id)
        .await
        .ok()
        .flatten()
        .filter(|record| record.tenant == tenant && record.agent_id == agent_id);
    match scoped {
        Some(_) => Ok(task_id),
        None => Err(GatewayError::TaskNotFound(task_id)),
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

/// `true` for an IPv6 address in the Unique Local Address range (`fc00::/7`,
/// RFC 4193) — the IPv6 analogue of IPv4's RFC 1918 private ranges.
/// Implemented by hand rather than a (still-unstable in `std`) `is_unique_local`
/// so this doesn't depend on a nightly-only API.
fn is_ipv6_unique_local(v6: Ipv6Addr) -> bool {
    (v6.segments()[0] & 0xfe00) == 0xfc00
}

/// `true` for an IPv6 address in the link-local unicast range (`fe80::/10`).
/// Implemented by hand for the same reason as [`is_ipv6_unique_local`].
fn is_ipv6_unicast_link_local(v6: Ipv6Addr) -> bool {
    (v6.segments()[0] & 0xffc0) == 0xfe80
}

/// `true` for an address in the Shared Address Space / CGNAT range
/// (`100.64.0.0/10`, RFC 6598) — cloud pod-network space, and the range
/// hosting Alibaba Cloud's `100.100.100.200` metadata endpoint, the same
/// class of target as the AWS link-local metadata address already refused
/// by [`Ipv4Addr::is_link_local`].
fn is_ipv4_cgnat(v4: Ipv4Addr) -> bool {
    let [a, b, ..] = v4.octets();
    a == 100 && (b & 0xC0) == 0x40
}

/// The IPv4 half of [`is_blocked_ip`], factored out so it can also be
/// applied to an IPv6 address that maps or is compatible with an IPv4
/// address (see [`is_blocked_ip`]'s own doc for why that matters).
fn is_ipv4_blocked(v4: Ipv4Addr) -> bool {
    v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || v4.is_unspecified()
        || is_ipv4_cgnat(v4)
}

/// Refuses loopback, RFC 1918 private, link-local (including the
/// `169.254.169.254` cloud metadata address, which falls under IPv4
/// link-local `169.254.0.0/16`), CGNAT (`100.64.0.0/10`, including
/// Alibaba Cloud's `100.100.100.200` metadata endpoint) and IPv6
/// unique-local ranges, plus the unspecified address in both families.
///
/// An IPv6 address that maps (`::ffff:a.b.c.d`) or is *compatible with*
/// (`::a.b.c.d`, the deprecated form) an IPv4 address is checked against
/// the same IPv4 rules as that address — `Ipv6Addr::to_ipv4` (not
/// `to_ipv4_mapped`, which only recognizes the mapped form) covers both,
/// so this cannot be bypassed by writing a blocked IPv4 target in either
/// IPv6-embedded form.
///
/// This is the one authority both the registration-time check (`set`,
/// literal IPs only) and the delivery-time check (`PushDispatcher`, every
/// resolved address on every attempt) call — there is exactly one definition
/// of "blocked address range" in this module.
fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_ipv4_blocked(v4),
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || is_ipv6_unique_local(v6)
                || is_ipv6_unicast_link_local(v6)
                || v6.to_ipv4().is_some_and(is_ipv4_blocked)
        }
    }
}

/// `true` if `host` (the URL authority's host, compared case-insensitively)
/// is in `allowlist` — the same operation both the registration-time check
/// below and the delivery-time check (`PushDispatcher`'s `PushAllowlist`)
/// perform, kept as one function so there is exactly one definition of
/// "allowlisted" in this module, the same way `is_blocked_ip` is the one
/// definition of "blocked range." A linear scan is intentional: this list is
/// operator-configured (`SYNAPSE_TASKS_PUSH_ALLOWLIST`), not request-sized.
fn allowlist_permits(allowlist: &[String], host: &str) -> bool {
    allowlist.iter().any(|h| h.eq_ignore_ascii_case(host))
}

/// The URL's host exactly as an operator would write it in
/// `SYNAPSE_TASKS_PUSH_ALLOWLIST`: a domain name as written (lowercased),
/// or a literal IP address *without* the `[...]` RFC 3986 delimiter
/// `Url::host_str()` keeps around an IPv6 literal. Reads `Url::host()`
/// (`url::Host`) rather than `host_str()` for exactly this reason — the
/// bracket is a URL-syntax artifact, not part of the host identity an
/// allowlist entry or `IpAddr::from_str` ever deals in.
fn canonical_host(url: &reqwest::Url) -> Option<String> {
    match url.host()? {
        url::Host::Domain(d) => Some(d.to_ascii_lowercase()),
        url::Host::Ipv4(v4) => Some(v4.to_string()),
        url::Host::Ipv6(v6) => Some(v6.to_string()),
    }
}

/// The URL's host as a literal IP address, or `None` for a domain name.
/// Reads `Url::host()` directly rather than re-parsing `Url::host_str()`:
/// for an IPv6 literal, `host_str()` returns the bracketed form
/// (`"[::1]"`), which `IpAddr::from_str` rejects outright — silently
/// treating a real IPv6 target as "not a literal IP" and letting it fall
/// through to the permissive hostname path. That bypass is exactly why
/// this function exists rather than every call site parsing `host_str()`
/// for itself.
fn literal_ip(url: &reqwest::Url) -> Option<IpAddr> {
    match url.host()? {
        url::Host::Ipv4(v4) => Some(IpAddr::V4(v4)),
        url::Host::Ipv6(v6) => Some(IpAddr::V6(v6)),
        url::Host::Domain(_) => None,
    }
}

/// Registration-time guard applied by `set`: refuses a `pushNotificationConfig.url`
/// whose host is already a literal blocked-range IP address (spec-external —
/// this plan's own SSRF hardening), *unless* that host is in `allowlist`
/// (`TaskBroker::push_allowlist()`, sourced from the same
/// `Config::tasks_push_allowlist` the delivery-time check is built from — see
/// the module docs for why both checks must honor the same list). Deliberately
/// narrow on the non-allowlisted path: it never resolves a hostname (that
/// would make every `set` call a network round trip, and could not catch
/// rebinding anyway — see the module docs), so a hostname that resolves
/// privately today passes this check and is caught instead by
/// `PushDispatcher`'s delivery-time re-resolution, which is the check this
/// plan's review focus is actually about.
fn validate_registration_target(url: &str, allowlist: &[String]) -> Result<(), GatewayError> {
    let parsed = reqwest::Url::parse(url).map_err(|e| {
        GatewayError::BadRequest(format!("invalid pushNotificationConfig.url: {e}"))
    })?;
    if canonical_host(&parsed).is_some_and(|h| allowlist_permits(allowlist, &h)) {
        return Ok(());
    }
    match literal_ip(&parsed) {
        Some(ip) if is_blocked_ip(ip) => Err(GatewayError::BadRequest(format!(
            "pushNotificationConfig.url resolves to a disallowed address ({ip}); \
             private, loopback, link-local and unique-local targets are refused \
             unless the host is in SYNAPSE_TASKS_PUSH_ALLOWLIST"
        ))),
        _ => Ok(()),
    }
}

async fn set(
    broker: &TaskBroker,
    tenant: &str,
    agent_id: &str,
    params: &Value,
) -> Result<Value, GatewayError> {
    let task_id = require_task_id(params, "tasks/pushNotificationConfig/set")?;
    let task_id = require_scoped_task(broker, tenant, agent_id, task_id).await?;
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
    validate_registration_target(&url, broker.push_allowlist())?;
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
async fn get(
    broker: &TaskBroker,
    tenant: &str,
    agent_id: &str,
    params: &Value,
) -> Result<Value, GatewayError> {
    let task_id = require_task_id(params, "tasks/pushNotificationConfig/get")?;
    let task_id = require_scoped_task(broker, tenant, agent_id, task_id).await?;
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
async fn list(
    broker: &TaskBroker,
    tenant: &str,
    agent_id: &str,
    params: &Value,
) -> Result<Value, GatewayError> {
    let task_id = require_task_id(params, "tasks/pushNotificationConfig/list")?;
    let task_id = require_scoped_task(broker, tenant, agent_id, task_id).await?;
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
async fn delete(
    broker: &TaskBroker,
    tenant: &str,
    agent_id: &str,
    params: &Value,
) -> Result<Value, GatewayError> {
    let task_id = require_task_id(params, "tasks/pushNotificationConfig/delete")?;
    let task_id = require_scoped_task(broker, tenant, agent_id, task_id).await?;
    let config_id = require_config_id(params, "tasks/pushNotificationConfig/delete")?;
    broker
        .delete_push_config(&task_id, &config_id)
        .await
        .map_err(|e| map_store_err(&task_id, e))?;
    Ok(Value::Null)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_blocked_ip_blocks_every_reserved_ipv4_range() {
        let blocked = [
            "127.0.0.1",       // loopback
            "10.0.0.1",        // RFC 1918 private
            "172.16.0.1",      // RFC 1918 private
            "192.168.1.1",     // RFC 1918 private
            "169.254.169.254", // link-local / cloud metadata (AWS, GCP)
            "169.254.0.1",     // link-local
            "0.0.0.0",         // unspecified
            "100.64.0.1",      // CGNAT lower bound
            "100.100.100.200", // CGNAT (Alibaba Cloud metadata)
            "100.127.255.255", // CGNAT upper bound
        ];
        for ip in blocked {
            assert!(is_blocked_ip(ip.parse().unwrap()), "{ip} must be blocked");
        }
    }

    #[test]
    fn is_blocked_ip_allows_ordinary_public_ipv4() {
        let allowed = [
            "8.8.8.8",
            "1.1.1.1",
            "93.184.216.34",
            "100.63.255.255", // just below the CGNAT range
            "100.128.0.0",    // just above the CGNAT range
        ];
        for ip in allowed {
            assert!(
                !is_blocked_ip(ip.parse().unwrap()),
                "{ip} must not be blocked"
            );
        }
    }

    #[test]
    fn is_blocked_ip_blocks_every_reserved_ipv6_range_and_embedded_ipv4() {
        let blocked = [
            "::1",                    // loopback
            "::",                     // unspecified
            "fd00::1",                // unique local
            "fdff:ffff::1",           // unique local, upper end of fc00::/7
            "fe80::1",                // link-local unicast
            "febf:ffff::1",           // link-local unicast, upper end of fe80::/10
            "::ffff:127.0.0.1",       // IPv4-mapped loopback
            "::ffff:169.254.169.254", // IPv4-mapped link-local metadata
            "::ffff:100.100.100.200", // IPv4-mapped CGNAT metadata
            "::127.0.0.1",            // IPv4-compatible (deprecated form) loopback
        ];
        for ip in blocked {
            assert!(is_blocked_ip(ip.parse().unwrap()), "{ip} must be blocked");
        }
    }

    #[test]
    fn is_blocked_ip_allows_ordinary_public_ipv6() {
        let allowed = [
            "2001:4860:4860::8888",
            "2606:4700:4700::1111",
            "::ffff:8.8.8.8", // IPv4-mapped, but the mapped address is public
        ];
        for ip in allowed {
            assert!(
                !is_blocked_ip(ip.parse().unwrap()),
                "{ip} must not be blocked"
            );
        }
    }

    #[test]
    fn allowlist_permits_matches_case_insensitively_and_denies_by_default() {
        let allow = vec!["Internal.Example.Corp".to_string(), "10.0.0.1".to_string()];
        assert!(allowlist_permits(&allow, "internal.example.corp"));
        assert!(allowlist_permits(&allow, "INTERNAL.EXAMPLE.CORP"));
        assert!(allowlist_permits(&allow, "10.0.0.1"));
        assert!(!allowlist_permits(&allow, "10.0.0.2"));
        assert!(!allowlist_permits(&Vec::new(), "anything"));
    }

    #[test]
    fn validate_registration_target_refuses_blocked_literals_in_both_address_families() {
        let no_allowlist: &[String] = &[];
        for url in [
            "http://127.0.0.1/hook",
            "http://169.254.169.254/latest/meta-data/",
            "http://[::1]/hook",
            "http://[fd00::1]/hook",
            "http://[::ffff:169.254.169.254]/hook",
        ] {
            assert!(
                validate_registration_target(url, no_allowlist).is_err(),
                "{url} must be refused"
            );
        }
    }

    #[test]
    fn validate_registration_target_allows_public_hosts_and_literals() {
        let no_allowlist: &[String] = &[];
        for url in [
            "https://example.com/hook",
            "http://8.8.8.8/hook",
            "http://[2001:4860:4860::8888]/hook",
        ] {
            assert!(
                validate_registration_target(url, no_allowlist).is_ok(),
                "{url} must be allowed"
            );
        }
    }

    #[test]
    fn validate_registration_target_honors_allowlist_for_both_address_families() {
        assert!(
            validate_registration_target("http://10.0.0.1/hook", &["10.0.0.1".to_string()]).is_ok()
        );
        assert!(
            validate_registration_target("http://[fd00::1]/hook", &["fd00::1".to_string()]).is_ok()
        );
        // An allowlist entry for a *different* host must not grant a pass.
        assert!(
            validate_registration_target("http://10.0.0.1/hook", &["10.0.0.2".to_string()])
                .is_err()
        );
    }
}

// ===========================================================================
// Delivery (Task 9): the signed JWT, per-attempt SSRF address checking, and
// bounded retry. `#[cfg(feature = "server")]` because it needs
// `synapse_identity::StsSigner` (optional, only pulled in by `server`) and a
// real `reqwest::Client`; the registration handlers above have no such
// dependency and stay unconditional.
// ===========================================================================

#[cfg(feature = "server")]
mod delivery {
    use std::collections::HashSet;
    use std::future::Future;
    use std::net::{IpAddr, SocketAddr};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::time::Duration;

    use backon::{ExponentialBuilder, Retryable};
    use chrono::Utc;
    use serde_json::{json, Value};
    use synapse_identity::MintTokenParams;
    use synapse_identity::StsSigner;
    use synapse_task_store::{EventFilter, NewTaskEvent, PushConfig, TaskState, TaskStore};
    use tokio::sync::mpsc;

    use super::is_blocked_ip;
    use crate::telemetry::GatewayMetrics;

    /// Bound on the background dispatch channel (mirrors `LedgerHandle`'s
    /// `capacity` parameter at `ledger/mod.rs:96`). A full channel drops the
    /// notification and counts `synapse_a2a_push_attempts_total{outcome="dropped"}`
    /// rather than ever blocking the caller — see [`PushHandle::notify`].
    const PUSH_CHANNEL_CAPACITY: usize = 1024;

    /// Lifetime of a push delivery's bearer JWT — long enough to outlast the
    /// retry budget below with room to spare.
    const PUSH_JWT_TTL_SECS: u64 = 300;
    /// The header a config's own `auth_token` (A2A's `pushNotificationConfig.token`,
    /// a caller-supplied shared secret) is carried on. Distinct from the
    /// `Authorization: Bearer` header, which always carries this gateway's
    /// own signed JWT — the two serve different receivers' needs: the JWT
    /// lets a receiver verify the sender's identity against this gateway's
    /// own JWKS with no shared secret at all; `auth_token`, when the caller
    /// supplied one at registration, is an additional credential of the
    /// caller's own choosing.
    const PUSH_TOKEN_HEADER: &str = "X-A2A-Notification-Token";

    /// Which `EventFilter` bit a firing event corresponds to, and what a
    /// receiver sees on the wire for it. `Terminal` carries the resulting
    /// `TaskState` so the delivered body can name it.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum PushEvent {
        Terminal(TaskState),
        InputRequired,
        Notify,
    }

    impl PushEvent {
        fn filter_flag(self) -> EventFilter {
            match self {
                Self::Terminal(_) => EventFilter::TERMINAL,
                Self::InputRequired => EventFilter::INPUT_REQUIRED,
                Self::Notify => EventFilter::NOTIFY,
            }
        }

        fn wire_name(self) -> &'static str {
            match self {
                Self::Terminal(_) => "terminal",
                Self::InputRequired => "input-required",
                Self::Notify => "notify",
            }
        }
    }

    /// Hosts exempt from [`is_blocked_ip`] at delivery time —
    /// `SYNAPSE_TASKS_PUSH_ALLOWLIST`, the escape hatch for deployments that
    /// genuinely need an internal push target. Matched against the URL's
    /// host string case-insensitively (not against a resolved address), so
    /// an allowlisted entry names the target the operator intends, not an
    /// IP that happens to be current today.
    ///
    /// Always built via [`PushAllowlist::new`] from `Config::tasks_push_allowlist`
    /// (parsed and validated once, at boot, in `config.rs` — loudly, not
    /// silently, on a malformed entry). This type does not parse
    /// `SYNAPSE_TASKS_PUSH_ALLOWLIST` itself: an earlier revision had its own
    /// `from_env` here, which read the env var again and silently dropped
    /// blank entries — the exact failure mode `config.rs`'s parser now
    /// refuses outright. That second, more lenient parser was dead code
    /// (nothing called it) but `pub`, so nothing would have caught a future
    /// caller reviving it and silently reintroducing the gap. Deleted
    /// rather than left unused.
    #[derive(Debug, Clone, Default)]
    pub struct PushAllowlist(HashSet<String>);

    impl PushAllowlist {
        /// Builds an allowlist from already-parsed host strings — in
        /// production, `Config::tasks_push_allowlist`.
        pub fn new(hosts: impl IntoIterator<Item = String>) -> Self {
            Self(hosts.into_iter().map(|h| h.to_ascii_lowercase()).collect())
        }

        fn allows(&self, host: &str) -> bool {
            self.0.contains(&host.to_ascii_lowercase())
        }
    }

    /// Resolves a hostname to the addresses it currently answers for.
    /// Abstracted so delivery can be tested against a resolver that returns
    /// something other than whatever the test machine's real DNS/hosts file
    /// says — in particular, a resolver that simulates rebinding (a
    /// different answer on a later call than an earlier one). Hand-written
    /// rather than built on the `async-trait` macro so implementing this
    /// trait never requires a caller (including this crate's own test
    /// binary) to depend on that crate.
    pub trait HostResolver: Send + Sync {
        fn resolve<'a>(
            &'a self,
            host: &'a str,
        ) -> Pin<Box<dyn Future<Output = std::io::Result<Vec<IpAddr>>> + Send + 'a>>;
    }

    /// The production [`HostResolver`]: real DNS (or `/etc/hosts`, via
    /// `tokio::net::lookup_host`), re-queried on every call — callers
    /// control re-resolution-per-attempt simply by calling this once per
    /// attempt, which is exactly what [`attempt_delivery`] does.
    pub struct SystemResolver;

    impl HostResolver for SystemResolver {
        fn resolve<'a>(
            &'a self,
            host: &'a str,
        ) -> Pin<Box<dyn Future<Output = std::io::Result<Vec<IpAddr>>> + Send + 'a>> {
            let host = host.to_string();
            Box::pin(async move {
                tokio::net::lookup_host((host.as_str(), 0))
                    .await
                    .map(|iter| iter.map(|addr| addr.ip()).collect())
            })
        }
    }

    /// Why one delivery attempt failed. [`is_retryable`] is the only place
    /// that inspects this enum to decide whether `backon` should try again —
    /// `Blocked` is the one variant that must never be retried: retrying a
    /// blocked attempt would just re-run the same check (harmless) but
    /// serves no purpose and would blur the metric between "blocked" and
    /// "exhausted", so it short-circuits the retry loop instead.
    #[derive(Debug, thiserror::Error)]
    enum DeliveryError {
        #[error("push target blocked by address policy: {0}")]
        Blocked(String),
        #[error("resolving push target host failed: {0}")]
        Resolve(String),
        #[error("push delivery http error: {0}")]
        Http(#[from] reqwest::Error),
        #[error("push delivery received non-success status {0}")]
        Status(u16),
        #[error("failed to mint push delivery token: {0}")]
        Sign(String),
    }

    fn is_retryable(e: &DeliveryError) -> bool {
        match e {
            DeliveryError::Blocked(_) => false,
            DeliveryError::Resolve(_) => true,
            DeliveryError::Sign(_) => false,
            DeliveryError::Http(err) => crate::resilience::is_retryable_reqwest(err),
            DeliveryError::Status(code) => {
                let status = reqwest::StatusCode::from_u16(*code)
                    .unwrap_or(reqwest::StatusCode::INTERNAL_SERVER_ERROR);
                status.is_server_error()
                    || status == reqwest::StatusCode::REQUEST_TIMEOUT
                    || status == reqwest::StatusCode::TOO_MANY_REQUESTS
            }
        }
    }

    /// Resolves `host` (skipping the resolver entirely when it is already an
    /// IP literal) and, unless `allowlist` exempts it, refuses it if any
    /// returned address is in a blocked range. Called fresh from inside
    /// [`attempt_delivery`] on every single retry attempt — never cached
    /// across attempts — which is what makes this the check that actually
    /// defeats DNS-rebinding, unlike a registration-time-only check.
    async fn resolve_checked(
        host: &str,
        resolver: &dyn HostResolver,
        allowlist: &PushAllowlist,
    ) -> Result<Vec<IpAddr>, DeliveryError> {
        let ips = match host.parse::<IpAddr>() {
            Ok(ip) => vec![ip],
            Err(_) => resolver
                .resolve(host)
                .await
                .map_err(|e| DeliveryError::Resolve(format!("'{host}': {e}")))?,
        };

        if allowlist.allows(host) {
            return Ok(ips);
        }

        match ips.iter().find(|ip| is_blocked_ip(**ip)) {
            Some(blocked) => Err(DeliveryError::Blocked(format!(
                "host '{host}' resolves to disallowed address {blocked}"
            ))),
            None => Ok(ips),
        }
    }

    /// One delivery attempt: re-resolve-and-check `url`'s host, then — only
    /// if that check passes — build a client pinned to exactly the
    /// validated address(es) (`resolve_to_addrs`, so the TCP connection this
    /// attempt makes cannot land anywhere the check above didn't itself
    /// approve) and POST the signed body. A blocked host never reaches the
    /// `reqwest::Client::builder()` call at all — no socket is ever opened
    /// for it.
    async fn attempt_delivery(
        url: &reqwest::Url,
        jwt: &str,
        push_token: Option<&str>,
        body: &serde_json::Value,
        allowlist: &PushAllowlist,
        resolver: &dyn HostResolver,
    ) -> Result<(), DeliveryError> {
        // `super::canonical_host`, not `url.host_str()`: for an IPv6
        // literal, `host_str()` is bracketed (`"[::1]"`), which neither
        // `resolve_checked`'s `IpAddr::from_str` fast path nor a real DNS
        // resolver accepts — the exact bracket bypass `validate_registration_target`
        // closed on the registration side (see its doc for the full
        // explanation). Using the same canonicalization here means an
        // IPv6 literal target is actually deliverable, not merely refused
        // by resolver quirk and mislabelled `exhausted` instead of `blocked`.
        let host = super::canonical_host(url)
            .ok_or_else(|| DeliveryError::Blocked("push url has no host".to_string()))?;
        let port = url.port_or_known_default().unwrap_or(80);

        let resolved = resolve_checked(&host, resolver, allowlist).await?;
        let addrs: Vec<SocketAddr> = resolved
            .into_iter()
            .map(|ip| SocketAddr::new(ip, port))
            .collect();

        let client = reqwest::Client::builder()
            .resolve_to_addrs(&host, &addrs)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()?;

        let mut req = client.post(url.clone()).bearer_auth(jwt).json(body);
        if let Some(token) = push_token {
            req = req.header(PUSH_TOKEN_HEADER, token);
        }

        let resp = req.send().await?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(DeliveryError::Status(resp.status().as_u16()))
        }
    }

    /// Mints the `ES256 at+jwt` bearer a receiver verifies against this
    /// gateway's own `/.well-known/jwks.json` (`auth.rs`'s `jwks_handler`,
    /// served from the very same [`StsSigner`]) — deliberately the existing
    /// STS signer and JWKS endpoint, not a second key or a second endpoint.
    ///
    /// `aud` is `"{PUSH_JWT_AUDIENCE_PREFIX}{receiver_origin}"` — bound to
    /// *this one delivery's* receiver, not a constant shared across every
    /// push delivery this gateway ever makes. A constant audience would let
    /// any one receiver that ever held a valid push JWT for a task replay
    /// it against any *other* webhook registered for that same task within
    /// the token's lifetime; binding `aud` to the receiver's own origin
    /// means a receiver's copy of the token is useless anywhere else. The
    /// `"push:"` prefix is the other half of this defense (see
    /// `crate::auth::PUSH_JWT_AUDIENCE_PREFIX`'s own doc): it lets this
    /// gateway's own general-purpose verifier recognize and refuse a push
    /// token outright, regardless of which receiver's origin follows the
    /// prefix, so a push token can never be replayed against this
    /// gateway's own protected API surface either. Each half alone is
    /// insufficient; together they close both replay directions.
    fn mint_push_jwt(
        signer: &StsSigner,
        task_id: &str,
        receiver_origin: &str,
    ) -> Result<String, DeliveryError> {
        let params = MintTokenParams {
            sub: format!("task:{task_id}"),
            aud: Some(format!(
                "{}{receiver_origin}",
                crate::auth::PUSH_JWT_AUDIENCE_PREFIX
            )),
            tenant: None,
            scopes: vec!["push".to_string()],
            agent_id: None,
            cnf_jkt: None,
            ttl_secs: PUSH_JWT_TTL_SECS,
        };
        signer
            .mint_access_token(&params)
            .map(|(jwt, _ttl)| jwt)
            .map_err(|e| DeliveryError::Sign(e.to_string()))
    }

    /// Appends one entry to `task_id`'s event log (`TaskStore::append_event`)
    /// recording a push-delivery outcome the task record must not lose
    /// silently — `"push_delivery_exhausted"` (every retryable attempt
    /// failed) and `"push_delivery_dropped"` (the dispatch channel was
    /// full) are the two callers of this today. Best-effort: a failure to
    /// append is logged, not propagated — the metric already recorded the
    /// outcome, so this is additional visibility on the task record, not
    /// the only record of what happened.
    async fn record_push_event(
        store: &dyn TaskStore,
        task_id: &str,
        event_type: &'static str,
        details: Value,
    ) {
        let event = NewTaskEvent {
            timestamp: Utc::now(),
            event_type: event_type.to_string(),
            details,
        };
        if let Err(e) = store.append_event(task_id, &event).await {
            tracing::warn!(
                task_id,
                event_type,
                error = %e,
                "failed to record push delivery outcome on task record"
            );
        }
    }

    /// The dispatcher-level dependencies every delivery needs, identical
    /// across every config a single `PushJob` fans out to — bundled so
    /// `deliver_with_retry` takes one borrow per *kind* of dependency
    /// rather than five, the same shared environment
    /// `PushDispatcher::spawn_with_resolver`'s loop already clones once
    /// per config.
    struct DeliveryDeps<'a> {
        signer: &'a StsSigner,
        allowlist: &'a PushAllowlist,
        resolver: &'a dyn HostResolver,
        metrics: &'a GatewayMetrics,
        store: &'a dyn TaskStore,
    }

    /// Runs one config's delivery to exhaustion (bounded retry with
    /// backoff, `resilience::Profile::Aggressive`'s already-defined 5
    /// attempts — reused rather than a second set of magic numbers) and
    /// records exactly one terminal outcome on
    /// `synapse_a2a_push_attempts_total{outcome}`: `"success"`, `"blocked"`
    /// (the SSRF check refused it — recorded once, since `Blocked` is never
    /// retried), or `"exhausted"` (every retryable attempt failed, or a
    /// single non-retryable-but-not-blocked failure like a malformed target
    /// or a 4xx the receiver will not accept on resubmission). An
    /// `"exhausted"` outcome is also appended to `task_id`'s own event log
    /// (`record_push_event`) — the metric alone names a count, not *which*
    /// task's delivery failed.
    async fn deliver_with_retry(
        task_id: &str,
        event: PushEvent,
        cfg: &PushConfig,
        deps: DeliveryDeps<'_>,
    ) {
        let DeliveryDeps {
            signer,
            allowlist,
            resolver,
            metrics,
            store,
        } = deps;
        let url = match reqwest::Url::parse(&cfg.url) {
            Ok(u) => u,
            Err(e) => {
                tracing::warn!(
                    task_id,
                    config_id = %cfg.config_id,
                    error = %e,
                    "push config url unparsable at delivery time; refusing"
                );
                metrics.push_attempt("blocked");
                return;
            }
        };
        let receiver_origin = url.origin().ascii_serialization();

        let mut body = json!({
            "taskId": task_id,
            "event": event.wire_name(),
        });
        // `Terminal` is the one event whose wire name alone is ambiguous:
        // `Completed`, `Failed`, `Canceled` and `Rejected` all serialize as
        // the same `"terminal"` `event` field, so without the resulting
        // state in the body a receiver cannot tell them apart without a
        // follow-up `tasks/get` — defeating much of the point of a
        // terminal notification in the first place.
        if let PushEvent::Terminal(state) = event {
            body["state"] = serde_json::to_value(state).unwrap_or(Value::Null);
        }

        let policy = crate::resilience::Profile::Aggressive.policy();
        let mut builder = ExponentialBuilder::default()
            .with_max_times(policy.max_attempts.saturating_sub(1) as usize)
            .with_min_delay(policy.initial_delay)
            .with_max_delay(policy.max_delay)
            .with_factor(policy.multiplier);
        if policy.jitter {
            builder = builder.with_jitter();
        }

        let outcome = (|| async {
            let jwt = mint_push_jwt(signer, task_id, &receiver_origin)?;
            attempt_delivery(
                &url,
                &jwt,
                cfg.auth_token.as_deref(),
                &body,
                allowlist,
                resolver,
            )
            .await
        })
        .retry(builder)
        .when(is_retryable)
        .notify(|err: &DeliveryError, dur: Duration| {
            tracing::warn!(
                task_id,
                config_id = %cfg.config_id,
                error = %err,
                next_delay_ms = dur.as_millis() as u64,
                "retrying push delivery",
            );
        })
        .await;

        match outcome {
            Ok(()) => metrics.push_attempt("success"),
            Err(DeliveryError::Blocked(reason)) => {
                tracing::warn!(
                    task_id,
                    config_id = %cfg.config_id,
                    reason,
                    "push delivery blocked by address policy; no request was sent"
                );
                metrics.push_attempt("blocked");
            }
            Err(e) => {
                tracing::warn!(
                    task_id,
                    config_id = %cfg.config_id,
                    error = %e,
                    "push delivery exhausted its retry budget"
                );
                metrics.push_attempt("exhausted");
                record_push_event(
                    store,
                    task_id,
                    "push_delivery_exhausted",
                    json!({
                        "configId": cfg.config_id,
                        "event": event.wire_name(),
                        "reason": e.to_string(),
                    }),
                )
                .await;
            }
        }
    }

    struct PushJob {
        task_id: String,
        event: PushEvent,
    }

    /// Fire-and-forget handle returned by [`PushDispatcher::spawn`]. Mirrors
    /// `LedgerHandle`'s shape (`ledger/mod.rs:96`) on purpose: [`notify`]
    /// never awaits delivery, so a state transition calling it can never be
    /// blocked by a slow or down receiver, retries, or backoff.
    ///
    /// [`notify`]: PushHandle::notify
    #[derive(Clone)]
    pub struct PushHandle {
        tx: mpsc::Sender<PushJob>,
        metrics: Arc<GatewayMetrics>,
        store: Arc<dyn TaskStore>,
    }

    impl PushHandle {
        /// Enqueues `event` for `task_id`; the background dispatcher loads
        /// that task's configs, filters to the ones whose `EventFilter`
        /// includes `event` (so an opted-out subscriber never receives a
        /// `Notify`, and a terminal/`InputRequired` subscriber never
        /// receives an event it didn't ask for), and delivers to each
        /// concurrently. Non-blocking: a full channel drops the
        /// notification and counts
        /// `synapse_a2a_push_attempts_total{outcome="dropped"}` rather than
        /// ever waiting, the same trade `LedgerHandle::enqueue` makes.
        ///
        /// A dropped notification also loses a terminal/`InputRequired`
        /// signal for `task_id` with nothing recorded against it, so —
        /// still without this method itself awaiting anything — it spawns
        /// a detached task to append a `"push_delivery_dropped"` event to
        /// `task_id`'s own log (`record_push_event`), the same visibility
        /// an exhausted delivery gets. Which config(s) would have received
        /// it is not yet known at this point (configs are only loaded once
        /// the background dispatcher picks the job up), so this event
        /// names the task and event only, not a `configId`.
        pub fn notify(&self, task_id: &str, event: PushEvent) {
            let job = PushJob {
                task_id: task_id.to_string(),
                event,
            };
            if self.tx.try_send(job).is_err() {
                self.metrics.push_attempt("dropped");
                let store = self.store.clone();
                let task_id = task_id.to_string();
                tokio::spawn(async move {
                    record_push_event(
                        store.as_ref(),
                        &task_id,
                        "push_delivery_dropped",
                        json!({
                            "event": event.wire_name(),
                            "reason": "push dispatch channel was full",
                        }),
                    )
                    .await;
                });
            }
        }
    }

    /// Lets `TaskBroker::apply` (`machine.rs`, unconditional) fire delivery
    /// through this handle without `machine.rs` ever naming `PushHandle` or
    /// `PushEvent` — see `super::super::machine::PushNotifier`'s own docs for
    /// why the trait lives there instead of here.
    impl crate::tasks::machine::PushNotifier for PushHandle {
        fn notify_terminal(&self, task_id: &str, state: TaskState) {
            self.notify(task_id, PushEvent::Terminal(state));
        }

        fn notify_input_required(&self, task_id: &str) {
            self.notify(task_id, PushEvent::InputRequired);
        }

        fn notify_ambient(&self, task_id: &str) {
            self.notify(task_id, PushEvent::Notify);
        }
    }

    /// Spawns the background dispatcher and returns the handle that feeds
    /// it. Takes the raw `Arc<dyn TaskStore>` (not a `TaskBroker`): delivery
    /// only ever reads `push_configs`, so it needs nothing else the broker
    /// offers.
    pub struct PushDispatcher;

    impl PushDispatcher {
        /// Production entry point: delivery re-resolves hosts through real
        /// DNS ([`SystemResolver`]).
        pub fn spawn(
            store: Arc<dyn TaskStore>,
            signer: Arc<StsSigner>,
            allowlist: PushAllowlist,
            metrics: Arc<GatewayMetrics>,
        ) -> PushHandle {
            Self::spawn_with_resolver(store, signer, allowlist, metrics, Arc::new(SystemResolver))
        }

        /// Same as [`PushDispatcher::spawn`], with an injectable
        /// [`HostResolver`] — the seam tests use to simulate DNS rebinding
        /// (a resolver whose answer differs from registration time to
        /// delivery time) without depending on real, flaky DNS.
        pub fn spawn_with_resolver(
            store: Arc<dyn TaskStore>,
            signer: Arc<StsSigner>,
            allowlist: PushAllowlist,
            metrics: Arc<GatewayMetrics>,
            resolver: Arc<dyn HostResolver>,
        ) -> PushHandle {
            let (tx, mut rx) = mpsc::channel::<PushJob>(PUSH_CHANNEL_CAPACITY);
            let worker_metrics = metrics.clone();
            let worker_store = store.clone();

            tokio::spawn(async move {
                while let Some(job) = rx.recv().await {
                    let configs = match worker_store.push_configs(&job.task_id).await {
                        Ok(configs) => configs,
                        Err(e) => {
                            tracing::warn!(
                                task_id = %job.task_id,
                                error = %e,
                                "failed to load push configs for delivery"
                            );
                            continue;
                        }
                    };

                    let flag = job.event.filter_flag();
                    for cfg in configs.into_iter().filter(|c| c.events.contains(flag)) {
                        let signer = signer.clone();
                        let allowlist = allowlist.clone();
                        let resolver = resolver.clone();
                        let metrics = worker_metrics.clone();
                        let store = worker_store.clone();
                        let task_id = job.task_id.clone();
                        let event = job.event;
                        tokio::spawn(async move {
                            deliver_with_retry(
                                &task_id,
                                event,
                                &cfg,
                                DeliveryDeps {
                                    signer: signer.as_ref(),
                                    allowlist: &allowlist,
                                    resolver: resolver.as_ref(),
                                    metrics: metrics.as_ref(),
                                    store: store.as_ref(),
                                },
                            )
                            .await;
                        });
                    }
                }
                tracing::warn!("push dispatcher background writer stopped");
            });

            PushHandle { tx, metrics, store }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn is_retryable_classifies_each_delivery_error_variant() {
            assert!(
                !is_retryable(&DeliveryError::Blocked("x".into())),
                "a blocked attempt must never be retried"
            );
            assert!(
                is_retryable(&DeliveryError::Resolve("x".into())),
                "a resolution failure is transient and must be retried"
            );
            assert!(
                !is_retryable(&DeliveryError::Sign("x".into())),
                "a signing failure is not network-transient and must not be retried"
            );
            assert!(is_retryable(&DeliveryError::Status(500)));
            assert!(is_retryable(&DeliveryError::Status(429)));
            assert!(is_retryable(&DeliveryError::Status(408)));
            assert!(
                !is_retryable(&DeliveryError::Status(404)),
                "a 4xx (other than 408/429) will not succeed on resubmission"
            );
            assert!(!is_retryable(&DeliveryError::Status(400)));
            assert!(!is_retryable(&DeliveryError::Status(401)));
        }
    }
}

#[cfg(feature = "server")]
pub use delivery::{
    HostResolver, PushAllowlist, PushDispatcher, PushEvent, PushHandle, SystemResolver,
};
