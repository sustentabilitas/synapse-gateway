//! Startup checks that the guardrails file and every policy a route names exist.

use crate::config::{AdminAddr, GuardrailsMode};
use crate::routing::embeddings::EmbeddingRouteTable;
use crate::routing::table::RouteTable;
use crate::tasks::TasksMode;

use super::policy::{Action, ClassifierConfig, GuardrailsConfig, Policy, ScannerSpec};

/// Under `Required`, fails when the file is missing or a chat or embedding
/// route names a policy the file does not define. Under `Optional`, logs a
/// warning for each instead.
pub fn validate_guardrails(
    mode: GuardrailsMode,
    path: &str,
    guardrails: Option<&GuardrailsConfig>,
    routes: &RouteTable,
    embed_routes: &EmbeddingRouteTable,
) -> anyhow::Result<()> {
    let Some(cfg) = guardrails else {
        return match mode {
            GuardrailsMode::Required => anyhow::bail!(
                "guardrails file '{path}' not found; set SYNAPSE_GUARDRAILS=optional to run without guardrails"
            ),
            GuardrailsMode::Optional => {
                tracing::warn!(path, "guardrails file absent; guardrails are off");
                Ok(())
            }
        };
    };
    validate_policy_keys(cfg, routes)?;
    let undefined: Vec<String> = routes
        .route_policies()
        .into_iter()
        .map(|(a, p)| ("route", a, p))
        .chain(
            embed_routes
                .route_policies()
                .into_iter()
                .map(|(a, p)| ("embedding", a, p)),
        )
        .filter(|(_, _, p)| !cfg.guardrails.contains_key(*p))
        .map(|(kind, alias, policy)| format!("{kind} '{alias}' names undefined policy '{policy}'"))
        .collect();
    match (undefined.is_empty(), mode) {
        (true, _) => Ok(()),
        (false, GuardrailsMode::Required) => anyhow::bail!(
            "{} in '{path}'; define them or set SYNAPSE_GUARDRAILS=optional",
            undefined.join("; ")
        ),
        (false, GuardrailsMode::Optional) => {
            undefined
                .iter()
                .for_each(|u| tracing::warn!("{u}; it is not scanned"));
            Ok(())
        }
    }
}

fn validate_surface_policy_refs<'a>(
    mode: GuardrailsMode,
    path: &str,
    guardrails: Option<&GuardrailsConfig>,
    surface: &str,
    entity_label: &str,
    refs: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> anyhow::Result<()> {
    let refs: Vec<(&'a str, &'a str)> = refs
        .into_iter()
        .map(|(id, p)| (id, p.trim()))
        .filter(|(_, p)| !p.is_empty())
        .collect();
    if refs.is_empty() {
        return Ok(());
    }
    let Some(cfg) = guardrails else {
        return match mode {
            GuardrailsMode::Required => anyhow::bail!(
                "guardrails file '{path}' not found; set SYNAPSE_GUARDRAILS=optional to run without guardrails"
            ),
            GuardrailsMode::Optional => {
                tracing::warn!(path, "guardrails file absent; {surface} guardrails are off");
                Ok(())
            }
        };
    };
    let undefined: Vec<String> = refs
        .into_iter()
        .filter(|(_, policy)| !cfg.guardrails.contains_key(*policy))
        .map(|(id, policy)| format!("{entity_label} '{id}' names undefined policy '{policy}'"))
        .collect();
    match (undefined.is_empty(), mode) {
        (true, _) => Ok(()),
        (false, GuardrailsMode::Required) => anyhow::bail!(
            "{} in '{path}'; define them or set SYNAPSE_GUARDRAILS=optional",
            undefined.join("; ")
        ),
        (false, GuardrailsMode::Optional) => {
            undefined
                .iter()
                .for_each(|u| tracing::warn!("{u}; it is not scanned"));
            Ok(())
        }
    }
}

/// Validates `(agent_id, policy)` references from A2A agents against
/// `guardrails`. Agents without an explicit policy are ignored by the caller;
/// if no agent names a policy, returns `Ok(())`.
pub fn validate_a2a_policy_refs<'a>(
    mode: GuardrailsMode,
    path: &str,
    guardrails: Option<&GuardrailsConfig>,
    agents: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> anyhow::Result<()> {
    validate_surface_policy_refs(mode, path, guardrails, "a2a", "a2a agent", agents)
}

/// Validates guardrail policy references declared in an `a2a.toml` seed file.
#[cfg(feature = "server")]
pub fn validate_a2a_policies(
    mode: GuardrailsMode,
    path: &str,
    guardrails: Option<&GuardrailsConfig>,
    a2a_seed: Option<&synapse_a2a::A2aSeedFile>,
) -> anyhow::Result<()> {
    let Some(seed) = a2a_seed else {
        return Ok(());
    };
    let agents = seed
        .a2a_agents
        .iter()
        .filter_map(|a| a.policy.as_deref().map(|p| (a.id.as_str(), p)));
    validate_a2a_policy_refs(mode, path, guardrails, agents)
}

/// Validates `(server_name, policy)` references from MCP servers against
/// `guardrails`. Servers without an explicit policy are ignored by the caller;
/// if no server names a policy, returns `Ok(())`.
pub fn validate_mcp_policy_refs<'a>(
    mode: GuardrailsMode,
    path: &str,
    guardrails: Option<&GuardrailsConfig>,
    servers: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> anyhow::Result<()> {
    validate_surface_policy_refs(mode, path, guardrails, "mcp", "mcp server", servers)
}

/// Validates guardrail policy references declared in an `mcp.toml` seed file.
#[cfg(feature = "server")]
pub fn validate_mcp_policies(
    mode: GuardrailsMode,
    path: &str,
    guardrails: Option<&GuardrailsConfig>,
    mcp_seed: Option<&synapse_mcp::McpSeedFile>,
) -> anyhow::Result<()> {
    let Some(seed) = mcp_seed else {
        return Ok(());
    };
    let servers = seed
        .mcp_servers
        .iter()
        .filter_map(|s| s.policy.as_deref().map(|p| (s.name.as_str(), p)));
    validate_mcp_policy_refs(mode, path, guardrails, servers)
}

/// Fails at boot (and on every later hot-reload candidate, since this is
/// called from the same `build_candidate_inputs` path both go through) when
/// an approval-gated setting — a policy scanner's `action = "approve"`, or
/// an A2A agent's `requiresApproval` — is configured while
/// `SYNAPSE_TASKS_MODE` is `Disabled`.
///
/// This is deliberately a hard failure, not a `warn!`: `TasksMode::Disabled`
/// means no task store is ever connected, so `Action::Approve` (and the
/// CRD's `requiresApproval`) would have nowhere to park a request — the
/// operator's own stated intent ("this must not reach the agent without a
/// human") would silently do nothing at request time instead. Guardrail
/// policies and `SYNAPSE_TASKS_MODE` are configured independently, so this
/// is easy to misconfigure; catching it here surfaces the conflict once, at
/// boot, before any traffic, rather than once per request into a log line
/// an operator has to go looking for.
///
/// Scoped to what is known declaratively at boot/reload time (the seed file
/// and the k8s overlay's `a2a_agents`, merged into one `DeclarativeA2aEntry`
/// map by the caller) — the same scope `validate_a2a_policies` already has
/// for policy references. An agent registered later through the runtime
/// admin API is outside this check, exactly as it is outside every other
/// boot-time validation in this module.
pub fn validate_approve_requires_tasks_enabled<'a>(
    tasks_mode: TasksMode,
    guardrails: Option<&GuardrailsConfig>,
    a2a_agents: impl IntoIterator<Item = (&'a str, bool)>,
) -> anyhow::Result<()> {
    if tasks_mode != TasksMode::Disabled {
        return Ok(());
    }
    if let Some(cfg) = guardrails {
        if let Some((name, scanner)) = cfg.guardrails.iter().find_map(|(name, p)| {
            p.scanners
                .iter()
                .find(|s| s.action() == Some(Action::Approve))
                .map(|s| (name.as_str(), s.kind()))
        }) {
            anyhow::bail!(
                "policy '{name}': scanner '{scanner}' uses action \"approve\", but \
                 SYNAPSE_TASKS_MODE is disabled; approval parking requires a task \
                 store (set SYNAPSE_TASKS_MODE=mirror or broker)"
            );
        }
    }
    if let Some((id, _)) = a2a_agents
        .into_iter()
        .find(|(_, requires_approval)| *requires_approval)
    {
        anyhow::bail!(
            "a2a agent '{id}' sets requiresApproval=true, but SYNAPSE_TASKS_MODE \
             is disabled; approval parking requires a task store (set \
             SYNAPSE_TASKS_MODE=mirror or broker)"
        );
    }
    Ok(())
}

/// Fails at boot (and on every later hot-reload candidate) when an
/// approval-gated setting — the same detection `validate_approve_requires_
/// tasks_enabled` uses: a policy scanner's `action = "approve"`, or an A2A
/// agent's `requiresApproval` — is configured while `SYNAPSE_ADMIN_ADDR` is
/// not `shared`.
///
/// This is the user's own binding ruling (Task 15): `server.rs`'s
/// `apps_with_reload` layers `auth_middleware` onto the admin router only
/// in its `shared_admin` branch (`SYNAPSE_ADMIN_ADDR=shared`) — the default
/// `AdminAddr::Listen("127.0.0.1:8081")` serves the admin router, Task 15's
/// `POST /internal/tasks/{id}/approve` included, on its own listener with
/// **no auth layer at all**. Building an auth layer for a dedicated admin
/// listener is explicitly out of scope, so the only way to keep an
/// approval gate from being served unauthenticated is to refuse to boot
/// with that combination: an unauthenticated approve route is worse than
/// no approval gate at all, so this is a hard failure, not a `warn!`,
/// naming both the policy/agent and the `SYNAPSE_ADMIN_ADDR` setting —
/// exactly the shape `validate_approve_requires_tasks_enabled` already
/// uses for the sibling misconfiguration.
pub fn validate_approval_gate_requires_shared_admin<'a>(
    tasks_mode: TasksMode,
    guardrails: Option<&GuardrailsConfig>,
    a2a_agents: impl IntoIterator<Item = (&'a str, bool)>,
    admin_addr: &AdminAddr,
) -> anyhow::Result<()> {
    if tasks_mode == TasksMode::Disabled || *admin_addr == AdminAddr::Shared {
        return Ok(());
    }
    if let Some(cfg) = guardrails {
        if let Some((name, scanner)) = cfg.guardrails.iter().find_map(|(name, p)| {
            p.scanners
                .iter()
                .find(|s| s.action() == Some(Action::Approve))
                .map(|s| (name.as_str(), s.kind()))
        }) {
            anyhow::bail!(
                "policy '{name}': scanner '{scanner}' uses action \"approve\", which parks \
                 requests for a human to resolve through the admin router's \
                 POST /internal/tasks/{{id}}/approve route — that route requires \
                 SYNAPSE_ADMIN_ADDR=shared so the admin router inherits authentication; \
                 the current setting serves it on its own listener \
                 (SYNAPSE_ADMIN_ADDR unset or '{admin_addr:?}') with no auth layer at all"
            );
        }
    }
    if let Some((id, _)) = a2a_agents
        .into_iter()
        .find(|(_, requires_approval)| *requires_approval)
    {
        anyhow::bail!(
            "a2a agent '{id}' sets requiresApproval=true, which parks requests for a human \
             to resolve through the admin router's POST /internal/tasks/{{id}}/approve route \
             — that route requires SYNAPSE_ADMIN_ADDR=shared so the admin router inherits \
             authentication; the current setting serves it on its own listener \
             (SYNAPSE_ADMIN_ADDR unset or '{admin_addr:?}') with no auth layer at all"
        );
    }
    Ok(())
}

const MASKABLE: [&str; 3] = ["secrets", "pii", "ban_substrings"];
/// Scanners `action = "approve"` (Task 14, spec §5.5) may be configured on.
/// A parked payload must be persisted to be resumable, and a payload parked
/// by a content-disclosure scanner (`secrets`, `pii`) would, by
/// construction, contain the exact credential or PII the scanner found —
/// so this list keeps that case from ever being the *approve-configured*
/// scanner itself. The complementary half of the guarantee —
/// `check_approve_alongside_unmasked_content_scanners` — closes the
/// remaining gap: a `secrets`/`pii` scanner *co-configured* in the same
/// policy, left to `block`/`mask`, so no flagged credential reaches the
/// task store by either path. This also matches what the gate is actually
/// for: gating risky agent *actions*, never releasing a content-disclosure
/// scanner's false positive, which is a policy-tuning problem, not an
/// approval-queue problem.
const ACTION_RISK_SCANNERS: [&str; 4] = [
    "data_exfil",
    "isolation_bypass",
    "role_override",
    "ban_substrings",
];
/// Scanners `output_scanners` rejects, with the reason shown in the error.
const INPUT_ONLY: [(&str, &str); 3] = [
    ("token_limit", ""),
    ("role_override", ""),
    ("prompt_injection", " (it includes role_override)"),
];

/// Fails on a policy key the engine cannot honour, naming the policy and key.
pub fn validate_policy_keys(cfg: &GuardrailsConfig, routes: &RouteTable) -> anyhow::Result<()> {
    cfg.guardrails.iter().try_for_each(|(name, p)| {
        check_policy(name, p)?;
        if let Some(c) = &p.classifier {
            check_classifier(name, c, routes)?;
        }
        Ok(())
    })
}

/// The checks on one policy that need no route table.
pub(crate) fn check_policy(name: &str, p: &Policy) -> anyhow::Result<()> {
    check_masks(name, "scanners", &p.scanners)?;
    check_masks(name, "output_scanners", &p.output_scanners)?;
    check_approves(name, "scanners", &p.scanners)?;
    // `output_scanners` screen an already-dispatched upstream response:
    // there is no inbound request left to park by the time they run, so
    // `action = "approve"` is refused there unconditionally — never merely
    // restricted to the action-risk list the way `scanners` is above.
    check_no_approve_in_output(name, &p.output_scanners)?;
    check_approve_alongside_unmasked_content_scanners(name, &p.scanners)?;
    if let Some((kind, why)) = p
        .output_scanners
        .iter()
        .find_map(|s| INPUT_ONLY.iter().find(|(k, _)| *k == s.kind()))
    {
        anyhow::bail!("policy '{name}': output_scanners cannot list '{kind}'{why}");
    }
    if p.output_holdback_chars == 0 {
        anyhow::bail!("policy '{name}': output_holdback_chars must be at least 1");
    }
    if let Some(ma) = &p.model_armor {
        super::model_armor::check_model_armor_config(name, ma)?;
    }
    Ok(())
}

fn check_masks(policy: &str, key: &str, specs: &[ScannerSpec]) -> anyhow::Result<()> {
    match specs
        .iter()
        .find(|s| s.action() == Some(Action::Mask) && !MASKABLE.contains(&s.kind()))
    {
        Some(s) => anyhow::bail!(
            "policy '{policy}': {key} scanner '{}' cannot use action \"mask\" (only secrets, pii, ban_substrings)",
            s.kind()
        ),
        None => Ok(()),
    }
}

/// Fails on `action = "approve"` configured on a scanner outside
/// `ACTION_RISK_SCANNERS` (spec §5.5, the user's binding restriction — see
/// `Action::Approve`'s own docs for the reason). Names the policy and the
/// scanner, the same shape `check_masks` uses for its own restriction.
fn check_approves(policy: &str, key: &str, specs: &[ScannerSpec]) -> anyhow::Result<()> {
    match specs
        .iter()
        .find(|s| s.action() == Some(Action::Approve) && !ACTION_RISK_SCANNERS.contains(&s.kind()))
    {
        Some(s) => anyhow::bail!(
            "policy '{policy}': {key} scanner '{}' cannot use action \"approve\" \
             (only data_exfil, isolation_bypass, role_override, ban_substrings)",
            s.kind()
        ),
        None => Ok(()),
    }
}

/// Fails on any `output_scanners` entry configured with `action = "approve"`,
/// regardless of scanner kind — see `check_policy`'s call site for why.
fn check_no_approve_in_output(policy: &str, specs: &[ScannerSpec]) -> anyhow::Result<()> {
    match specs.iter().find(|s| s.action() == Some(Action::Approve)) {
        Some(s) => anyhow::bail!(
            "policy '{policy}': output_scanners scanner '{}' cannot use action \"approve\" \
             (there is no inbound request left to park once output is being scanned)",
            s.kind()
        ),
        None => Ok(()),
    }
}

/// Fails when a policy's `scanners` mixes an `action = "approve"` scanner
/// with a `secrets`/`pii` scanner that could let its own match through
/// un-blocked and un-masked. "No flagged credential is ever written to
/// the task store" (the reason `Action::Approve` is restricted to
/// action-risk scanners in the first place) is a property of the
/// *policy*, not of the approve-configured scanner alone: a co-configured
/// `secrets`/`pii` scanner that neither blocks nor masks lets the exact
/// credential or PII it found through untouched into the same request
/// `handle_approval_park` then persists verbatim. Reviewed and ruled by
/// the user: extend validation rather than merely documenting the gap, so
/// an operator who wants approval-on-exfil *and* logging-on-secrets is
/// forced to pick `mask` (or `block`) for the secrets/pii scanner instead
/// of silently keeping the credential on disk.
///
/// Deliberately **not** symmetric between the two kinds — see
/// `content_scanner_may_leak_unblocked`'s own docs for why an *unset*
/// action is safe for `secrets` but not for `pii`; a fix-round-1 version
/// of this check treated both the same and refused a safe configuration
/// as a result.
fn check_approve_alongside_unmasked_content_scanners(
    policy: &str,
    specs: &[ScannerSpec],
) -> anyhow::Result<()> {
    if !specs.iter().any(|s| s.action() == Some(Action::Approve)) {
        return Ok(());
    }
    match specs.iter().find(|s| content_scanner_may_leak_unblocked(s)) {
        Some(s) => anyhow::bail!(
            "policy '{policy}': scanner '{}' is configured alongside an \"approve\"-actioned \
             scanner but does not use action \"block\" or \"mask\" — a parked request would \
             persist the exact credential or PII it found; set action = \"mask\" (or \
             \"block\") on '{}'",
            s.kind(),
            s.kind()
        ),
        None => Ok(()),
    }
}

/// Whether a `secrets`/`pii` scanner spec could let its own match through
/// un-blocked and un-masked — `false` for every other scanner kind, which
/// this check does not apply to at all.
///
/// Not symmetric between the two kinds, verified against the actual
/// scanner definitions rather than assumed:
///
/// - `secrets` (`SecretsScan::new`, `guard/scanners.rs`): every one of its
///   eight patterns is built through the `secret_pattern` helper, which
///   hardcodes `.with_severity(Severity::Block)`, and `build()` offers no
///   severity override for `"secrets"`. So an *unset* action resolves,
///   via `effect()`'s severity-driven default, to `Action::Block` for
///   every possible match — genuinely safe, identical to spelling out
///   `action = "block"`. Only an *explicit* `Log`/`Notify` is unsafe: it
///   overrides that default and neuters the block for every match
///   regardless of severity.
/// - `pii` (`llm_guard::PiiPatterns`): not uniform. A checksum-validated
///   match (credit card via Luhn, IBAN via mod-97) is `Severity::Block`,
///   but a shape-only match (email, phone — no checksum to run) is
///   deliberately `Severity::Warn`, so the caller can decide whether to
///   refuse or just log + redact. An *unset* action resolves a `Warn`
///   match to `Action::Log` — exactly the "neither blocks nor masks" case
///   this restriction exists to catch — so `pii` needs an *explicit*
///   `Block`/`Mask` to be safe; unset is not enough.
fn content_scanner_may_leak_unblocked(s: &ScannerSpec) -> bool {
    let explicitly_safe = matches!(s.action(), Some(Action::Block) | Some(Action::Mask));
    let unset_is_safe = s.kind() == "secrets" && s.action().is_none();
    matches!(s.kind(), "secrets" | "pii") && !explicitly_safe && !unset_is_safe
}

/// Fails at boot (and on every later hot-reload candidate) when a policy
/// containing an `action = "approve"` scanner is reachable from a surface
/// other than A2A agents. `Policy` has no per-lane scanner sets — one
/// `scanners` list applies to whatever names the policy — and
/// `Action::Approve` is consumed in exactly one place, `a2a_proxy.rs`'s
/// park decision: the chat/passthrough lane only ever reads
/// `GuardDecision::masked`, MCP and embeddings only ever act on an `Err`
/// verdict. A chat route, embedding route, or MCP server reaching a shared
/// policy would otherwise see `outcome="approve"` in the metrics for a
/// request that reached the model or tool with no gate at all — ordinary
/// configuration, not a corner case. The same boot-vs-request-time
/// reasoning as `validate_approve_requires_tasks_enabled` applies: surface
/// this once, at boot, rather than silently per request.
///
/// Callers must pass **effective**, not merely explicit, `(id, policy)`
/// pairs — every alias/server, including ones with no `policy` field at
/// all. `Gateway::guard_lane` (the one chokepoint every chat, embedding,
/// and MCP call screens through) resolves an absent policy to the literal
/// name `"default"` at request time, so a policy named `"default"`
/// carrying an approve scanner is reachable from *every* policy-less
/// route or server — the exact common case this check exists for. Passing
/// only explicit references (e.g. `RouteTable::route_policies`) would miss
/// that pairing entirely; `RouteTable`/`EmbeddingRouteTable::
/// effective_policies` resolve it the same way the request path does.
///
/// Also checks two surfaces no caller-supplied reference set could ever
/// enumerate, because neither is alias-bound — both resolve to the
/// literal name `"default"` unconditionally, verified by reading each
/// call site rather than assumed to share one pattern (fix round 2's own
/// lesson). Both are config-aware: the Gemini check fires only under
/// `PassthroughModels::Any` (the default is `Routed`, which blocks the
/// fallback before screening); the Jev check fires only when
/// `TYPESAFE_API_KEY` is configured (otherwise that lane rejects before
/// screening).
/// - The Gemini-native passthrough lane's own fallback
///   (`RouteTable::passthrough_policies`): for a model *no route lists at
///   all*, it returns `["default"]`, but only under `PassthroughModels::Any`.
/// - The Jev-native passthrough lane (`server.rs`'s `forward_jev`):
///   screens every request via `guard_lane(..., None, GuardLane::Jev,
///   ...)`, but only when `TYPESAFE_API_KEY` is set.
pub fn validate_approve_only_on_a2a<'a>(
    config: &crate::config::Config,
    guardrails: Option<&GuardrailsConfig>,
    chat_routes: impl IntoIterator<Item = (&'a str, &'a str)>,
    embedding_routes: impl IntoIterator<Item = (&'a str, &'a str)>,
    mcp_servers: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> anyhow::Result<()> {
    let Some(cfg) = guardrails else {
        return Ok(());
    };
    check_no_approve_ref(cfg, "chat routing", "route", chat_routes)?;
    check_no_approve_ref(
        cfg,
        "embedding routing",
        "embedding route",
        embedding_routes,
    )?;
    check_no_approve_ref(cfg, "mcp", "mcp server", mcp_servers)?;

    // Gemini passthrough fallback is only reachable under PassthroughModels::Any
    if config.passthrough_models == crate::config::PassthroughModels::Any {
        check_no_approve_ref(
            cfg,
            "passthrough",
            "gemini-native (any model no route lists)",
            [("default", "default")],
        )?;
    }

    // Jev passthrough is only reachable when TYPESAFE_API_KEY is configured
    if config.env.contains_key("TYPESAFE_API_KEY") {
        check_no_approve_ref(cfg, "passthrough", "jev-native", [("default", "default")])?;
    }

    Ok(())
}

fn check_no_approve_ref<'a>(
    cfg: &GuardrailsConfig,
    surface: &str,
    entity_label: &str,
    refs: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> anyhow::Result<()> {
    for (id, policy_name) in refs {
        let Some(p) = cfg.guardrails.get(policy_name) else {
            continue;
        };
        if let Some(s) = p
            .scanners
            .iter()
            .find(|s| s.action() == Some(Action::Approve))
        {
            let remedy = if surface == "passthrough" {
                format!("rename policy '{policy_name}' to avoid the implicit fallback, or use block/mask/log on '{}'", s.kind())
            } else {
                format!(
                    "use block/mask/log on '{}' or stop naming '{policy_name}' from {surface}",
                    s.kind()
                )
            };
            anyhow::bail!(
                "{entity_label} '{id}' names policy '{policy_name}' whose scanner '{}' uses \
                 action \"approve\", but {surface} has no approval-parking mechanism (only \
                 A2A agents do) — {remedy}",
                s.kind(),
            );
        }
    }
    Ok(())
}

fn check_classifier(policy: &str, c: &ClassifierConfig, routes: &RouteTable) -> anyhow::Result<()> {
    let legs = routes.legs(&c.route).ok_or_else(|| {
        anyhow::anyhow!(
            "policy '{policy}': classifier route '{}' is not defined",
            c.route
        )
    })?;
    if !legs.iter().any(|l| l.provider == "typesafe") {
        anyhow::bail!(
            "policy '{policy}': classifier route '{}' has no typesafe leg",
            c.route
        );
    }
    if c.questions.is_empty() {
        anyhow::bail!("policy '{policy}': classifier needs at least one entry in questions");
    }
    c.questions.iter().try_for_each(|(q, spec)| {
        if !(0.0..=1.0).contains(&spec.threshold) {
            anyhow::bail!(
                "policy '{policy}': classifier question '{q}' threshold must be within 0..1"
            );
        }
        if spec.action == Some(Action::Mask) {
            anyhow::bail!(
                "policy '{policy}': classifier question '{q}' cannot use action \"mask\""
            );
        }
        // A classifier question's match is named `classifier.<question>`,
        // never one of `ACTION_RISK_SCANNERS` — so `approve` is refused
        // here unconditionally, the same restriction `check_approves`
        // enforces for `scanners`/`output_scanners`, for the same §5.5
        // reason (see `Action::Approve`'s own docs).
        if spec.action == Some(Action::Approve) {
            anyhow::bail!(
                "policy '{policy}': classifier question '{q}' cannot use action \"approve\" \
                 (only data_exfil, isolation_bypass, role_override, ban_substrings scanners)"
            );
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn routes() -> RouteTable {
        RouteTable::from_toml_str(
            r#"
            [routes."a"]
            policy = "strict"
            legs = [{ provider = "vertex", model = "m" }]
            [routes."b"]
            legs = [{ provider = "vertex", model = "m" }]
        "#,
        )
        .unwrap()
    }

    fn embeds() -> EmbeddingRouteTable {
        EmbeddingRouteTable::from_toml_str(
            r#"[embeddings."e"]
               dimensions = 4
               policy = "embed_only"
               legs = [{ provider = "vertex", model = "x" }]"#,
        )
        .unwrap()
    }

    fn test_config() -> crate::config::Config {
        use std::collections::HashMap;
        let mut env = HashMap::new();
        env.insert("SYNAPSE_LISTEN".to_string(), "0.0.0.0:0".to_string());
        env.insert("SYNAPSE_ADMIN".to_string(), "0.0.0.0:0".to_string());
        crate::config::Config::from_env_map(&env).unwrap()
    }

    fn test_config_with_passthrough_any() -> crate::config::Config {
        use std::collections::HashMap;
        let mut env = HashMap::new();
        env.insert("SYNAPSE_LISTEN".to_string(), "0.0.0.0:0".to_string());
        env.insert("SYNAPSE_ADMIN".to_string(), "0.0.0.0:0".to_string());
        env.insert("SYNAPSE_PASSTHROUGH_MODELS".to_string(), "any".to_string());
        crate::config::Config::from_env_map(&env).unwrap()
    }

    fn cfg(toml: &str) -> GuardrailsConfig {
        GuardrailsConfig::from_toml_str(toml).unwrap()
    }

    const BOTH: &str = "[guardrails.strict]\nscanners = []\n[guardrails.embed_only]\nscanners = []";

    #[test]
    fn required_without_a_file_fails_and_optional_passes() {
        let err = validate_guardrails(
            GuardrailsMode::Required,
            "g.toml",
            None,
            &routes(),
            &embeds(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("g.toml") && err.contains("SYNAPSE_GUARDRAILS"),
            "{err}"
        );
        assert!(validate_guardrails(
            GuardrailsMode::Optional,
            "g.toml",
            None,
            &routes(),
            &embeds()
        )
        .is_ok());
    }

    #[test]
    fn undefined_policies_fail_under_required_and_pass_under_optional() {
        let only_strict = cfg("[guardrails.strict]\nscanners = []");
        let err = validate_guardrails(
            GuardrailsMode::Required,
            "g.toml",
            Some(&only_strict),
            &routes(),
            &embeds(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("embedding 'e'") && err.contains("embed_only"),
            "{err}"
        );
        assert!(validate_guardrails(
            GuardrailsMode::Optional,
            "g.toml",
            Some(&only_strict),
            &routes(),
            &embeds()
        )
        .is_ok());
    }

    #[test]
    fn undefined_chat_route_policy_fails_under_required() {
        let only_embed = cfg("[guardrails.embed_only]\nscanners = []");
        let err = validate_guardrails(
            GuardrailsMode::Required,
            "g.toml",
            Some(&only_embed),
            &routes(),
            &embeds(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("route 'a'") && err.contains("'strict'"),
            "{err}"
        );
    }

    #[test]
    fn every_policy_defined_passes_even_without_default() {
        assert!(validate_guardrails(
            GuardrailsMode::Required,
            "g.toml",
            Some(&cfg(BOTH)),
            &routes(),
            &embeds()
        )
        .is_ok());
    }

    fn routes_with_classifier() -> RouteTable {
        RouteTable::from_toml_str(
            r#"[routes."guard-classifier"]
               legs = [{ provider = "typesafe", model = "jev-latest" }]
               [routes."fast"]
               legs = [{ provider = "qwen", model = "qwen-max" }]"#,
        )
        .unwrap()
    }

    fn check(toml: &str) -> anyhow::Result<()> {
        validate_policy_keys(
            &GuardrailsConfig::from_toml_str(toml).unwrap(),
            &routes_with_classifier(),
        )
    }

    #[test]
    fn mask_is_accepted_on_secrets_pii_and_ban_substrings() {
        check(
            r#"[guardrails.p]
            scanners = [{ type = "secrets", action = "mask" }, { type = "pii", action = "mask" },
                        { type = "ban_substrings", substrings = ["x"], action = "mask" }]"#,
        )
        .unwrap();
    }

    #[test]
    fn mask_on_other_scanners_fails_naming_policy_and_scanner() {
        let err = check(
            r#"[guardrails.p]
            scanners = [{ type = "token_limit", max_chars = 10, action = "mask" }]"#,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("'p'") && err.contains("token_limit") && err.contains("mask"),
            "{err}"
        );
    }

    #[test]
    fn output_scanners_reject_token_limit_and_role_override() {
        for kind in [
            "{ type = \"token_limit\", max_chars = 10 }",
            "\"role_override\"",
        ] {
            let err = check(&format!(
                "[guardrails.p]\nscanners = []\noutput_scanners = [{kind}]"
            ))
            .unwrap_err()
            .to_string();
            assert!(err.contains("output_scanners"), "{err}");
        }
    }

    #[test]
    fn output_scanners_reject_prompt_injection_naming_role_override() {
        let err = check("[guardrails.p]\nscanners = []\noutput_scanners = [\"prompt_injection\"]")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("'p'")
                && err.contains("prompt_injection")
                && err.contains("role_override"),
            "{err}"
        );
    }

    #[test]
    fn holdback_must_be_positive() {
        let err = check("[guardrails.p]\nscanners = []\noutput_holdback_chars = 0")
            .unwrap_err()
            .to_string();
        assert!(err.contains("output_holdback_chars"), "{err}");
    }

    #[test]
    fn holdback_alone_is_accepted() {
        check("[guardrails.p]\nscanners = []\noutput_holdback_chars = 64").unwrap();
    }

    #[test]
    fn approve_action_on_secrets_scanner_fails_validation() {
        let err = check(
            r#"[guardrails.p]
            scanners = [{ type = "secrets", action = "approve" }]"#,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("'p'") && err.contains("secrets") && err.contains("approve"),
            "{err}"
        );
    }

    #[test]
    fn approve_action_on_pii_scanner_fails_validation() {
        let err = check(
            r#"[guardrails.p]
            scanners = [{ type = "pii", action = "approve" }]"#,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("'p'") && err.contains("pii") && err.contains("approve"),
            "{err}"
        );
    }

    #[test]
    fn approve_action_on_action_risk_scanners_validates() {
        check(
            r#"[guardrails.p]
            scanners = [
              { type = "data_exfil", action = "approve" },
              { type = "isolation_bypass", action = "approve" },
              { type = "role_override", action = "approve" },
              { type = "ban_substrings", substrings = ["x"], action = "approve" },
            ]"#,
        )
        .unwrap();
    }

    #[test]
    fn approve_action_is_refused_on_output_scanners_even_for_action_risk_kinds() {
        let err = check(
            r#"[guardrails.p]
            scanners = []
            output_scanners = [{ type = "ban_substrings", substrings = ["x"], action = "approve" }]"#,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("'p'") && err.contains("output_scanners") && err.contains("approve"),
            "{err}"
        );
    }

    #[test]
    fn approve_action_on_a_classifier_question_fails_validation() {
        let toml = "[guardrails.p]\nscanners = []\n[guardrails.p.classifier]\n\
                     route = \"guard-classifier\"\n\
                     [guardrails.p.classifier.questions.q]\ninstructions = \"x\"\n\
                     threshold = 0.5\naction = \"approve\"";
        let err = check(toml).unwrap_err().to_string();
        assert!(
            err.contains("'p'") && err.contains("classifier") && err.contains("approve"),
            "{err}"
        );
    }

    #[test]
    fn approve_action_configured_with_tasks_disabled_fails_boot_naming_policy_and_mode() {
        let cfg = cfg(r#"[guardrails.p]
            scanners = [{ type = "role_override", action = "approve" }]"#);
        let err = validate_approve_requires_tasks_enabled(
            TasksMode::Disabled,
            Some(&cfg),
            std::iter::empty(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("'p'")
                && err.contains("role_override")
                && err.contains("approve")
                && err.to_ascii_lowercase().contains("disabled"),
            "error must name both the offending policy/scanner and the mode: {err}"
        );
    }

    #[test]
    fn agent_requires_approval_with_tasks_disabled_fails_boot_naming_agent_and_mode() {
        // No guardrail policy at all — the agent's own `requiresApproval`
        // flag is the only reason this must fail, proving the agent check
        // runs independently of the guardrails-config check above it.
        let err = validate_approve_requires_tasks_enabled(
            TasksMode::Disabled,
            None,
            [("ghg-agent", true)],
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("'ghg-agent'")
                && err.to_ascii_lowercase().contains("disabled")
                && err.contains("SYNAPSE_TASKS_MODE"),
            "error must name both the offending agent and the mode: {err}"
        );
    }

    #[test]
    fn approve_configured_with_tasks_enabled_passes() {
        let cfg = cfg(r#"[guardrails.p]
            scanners = [{ type = "role_override", action = "approve" }]"#);
        assert!(validate_approve_requires_tasks_enabled(
            TasksMode::Mirror,
            Some(&cfg),
            [("ghg-agent", true)],
        )
        .is_ok());
        assert!(validate_approve_requires_tasks_enabled(
            TasksMode::Broker,
            Some(&cfg),
            [("ghg-agent", true)],
        )
        .is_ok());
    }

    #[test]
    fn neither_approve_nor_requires_approval_passes_even_with_tasks_disabled() {
        let cfg =
            cfg("[guardrails.p]\nscanners = [{ type = \"role_override\", action = \"block\" }]");
        assert!(validate_approve_requires_tasks_enabled(
            TasksMode::Disabled,
            Some(&cfg),
            [("agent-a", false), ("agent-b", false)],
        )
        .is_ok());
        assert!(validate_approve_requires_tasks_enabled(
            TasksMode::Disabled,
            None,
            std::iter::empty()
        )
        .is_ok());
    }

    const APPROVE_POLICY: &str = r#"[guardrails.default]
        scanners = [{ type = "role_override", action = "approve" }]"#;

    #[test]
    fn approve_policy_named_by_a_chat_route_fails_boot() {
        let cfg = cfg(APPROVE_POLICY);
        let err = validate_approve_only_on_a2a(
            &test_config(),
            Some(&cfg),
            [("fast-chat", "default")],
            std::iter::empty(),
            std::iter::empty(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("route 'fast-chat'")
                && err.contains("'default'")
                && err.contains("role_override")
                && err.contains("approve"),
            "{err}"
        );
    }

    #[test]
    fn approve_policy_named_by_an_embedding_route_fails_boot() {
        let cfg = cfg(APPROVE_POLICY);
        let err = validate_approve_only_on_a2a(
            &test_config(),
            Some(&cfg),
            std::iter::empty(),
            [("embed-default", "default")],
            std::iter::empty(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("embedding route 'embed-default'") && err.contains("'default'"),
            "{err}"
        );
    }

    #[test]
    fn approve_policy_named_by_an_mcp_server_fails_boot() {
        let cfg = cfg(APPROVE_POLICY);
        let err = validate_approve_only_on_a2a(
            &test_config(),
            Some(&cfg),
            std::iter::empty(),
            std::iter::empty(),
            [("erp", "default")],
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("mcp server 'erp'") && err.contains("'default'"),
            "{err}"
        );
    }

    #[test]
    fn approve_policy_named_only_by_a2a_passes() {
        // Named anything *other* than "default" — the two constant-
        // fallback passthrough surfaces (fix round 3, Important 3) always
        // reach "default" regardless of routes.toml content, so a policy
        // actually scoped to A2A only must not be named that.
        let approve_cfg = cfg(r#"[guardrails.a2a-only]
            scanners = [{ type = "role_override", action = "approve" }]"#);
        // No chat/embedding/mcp refs at all — only A2A would ever name
        // this policy, which is exactly what `Action::Approve` is for.
        assert!(validate_approve_only_on_a2a(
            &test_config(),
            Some(&approve_cfg),
            std::iter::empty(),
            std::iter::empty(),
            std::iter::empty(),
        )
        .is_ok());
        // A non-approve policy shared across every surface is fine too.
        let plain = cfg("[guardrails.default]\nscanners = [\"secrets\"]");
        assert!(validate_approve_only_on_a2a(
            &test_config(),
            Some(&plain),
            [("fast-chat", "default")],
            [("embed-default", "default")],
            [("erp", "default")],
        )
        .is_ok());
        assert!(validate_approve_only_on_a2a(
            &test_config(),
            None,
            std::iter::empty(),
            std::iter::empty(),
            std::iter::empty()
        )
        .is_ok());
    }

    /// Fix round 3, Important 3: a policy named `"default"` carrying an
    /// approve scanner fails boot *even with zero chat/embedding/mcp refs
    /// at all* — the Gemini-native passthrough fallback (any model no
    /// route lists) and the Jev-native passthrough lane both resolve to
    /// exactly that literal name unconditionally, so no amount of leaving
    /// routes/embeddings/mcp unconfigured makes this configuration safe.
    #[test]
    fn approve_policy_named_default_fails_boot_via_constant_passthrough_fallback_alone() {
        let cfg = cfg(APPROVE_POLICY);
        let err = validate_approve_only_on_a2a(
            &test_config_with_passthrough_any(),
            Some(&cfg),
            std::iter::empty(),
            std::iter::empty(),
            std::iter::empty(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("passthrough")
                && err.contains("'default'")
                && err.contains("role_override")
                && err.contains("approve"),
            "{err}"
        );
    }

    /// Fix round 4: with the default PassthroughModels::Routed and no
    /// TYPESAFE_API_KEY, an approve scanner on `"default"` boots
    /// successfully — both passthrough entries are unreachable, so no
    /// over-refusal occurs. This proves the round-4 gating actually removed
    /// the false rejection, not merely narrowed it.
    #[test]
    fn approve_on_default_policy_boots_with_default_config_no_key() {
        let cfg = cfg(APPROVE_POLICY);
        // test_config() has PassthroughModels::Routed (default) and no TYPESAFE_API_KEY.
        assert!(validate_approve_only_on_a2a(
            &test_config(),
            Some(&cfg),
            std::iter::empty(),
            std::iter::empty(),
            std::iter::empty(),
        )
        .is_ok());
    }

    #[test]
    fn approve_alongside_a_bare_secrets_scanner_passes_validation() {
        // Fix round 3, Critical 1: every `secrets` pattern hardcodes
        // `Severity::Block` (`secret_pattern`, `guard/scanners.rs`), and
        // `build()` offers no severity override for `"secrets"`, so an
        // *unset* action always resolves to `Action::Block` — a blocking
        // match never reaches `approve_scanners` at all (`guard/
        // engine.rs`'s blockers-take-precedence check). This is safe, and
        // must not fail boot: a fix-round-1 version of this check treated
        // it the same as `pii` and refused this exact safe configuration.
        check(
            r#"[guardrails.p]
            scanners = [{ type = "role_override", action = "approve" }, "secrets"]"#,
        )
        .unwrap();
        check(
            r#"[guardrails.p]
            scanners = [{ type = "role_override", action = "approve" }, { type = "secrets" }]"#,
        )
        .unwrap();
    }

    #[test]
    fn approve_alongside_secrets_set_to_log_or_notify_fails_validation() {
        // An *explicit* Log/Notify, unlike an unset action, overrides the
        // scanner's own always-Block severity and genuinely neither
        // blocks nor masks — still unsafe.
        for action in ["log", "notify"] {
            let err = check(&format!(
                r#"[guardrails.p]
                scanners = [{{ type = "role_override", action = "approve" }},
                            {{ type = "secrets", action = "{action}" }}]"#
            ))
            .unwrap_err()
            .to_string();
            assert!(err.contains("'p'") && err.contains("secrets"), "{err}");
        }
    }

    #[test]
    fn approve_alongside_an_unset_or_logged_pii_scanner_fails_validation() {
        // Unlike `secrets`, `pii` (`llm_guard::PiiPatterns`) is not
        // uniform severity: a shape-only match (email, phone) is
        // `Severity::Warn`, which an unset action resolves to
        // `Action::Log` — so unset is *not* safe for `pii`, unlike for
        // `secrets`.
        let err = check(
            r#"[guardrails.p]
            scanners = [{ type = "data_exfil", action = "approve" }, { type = "pii" }]"#,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("'p'") && err.contains("pii"), "{err}");

        let err_log = check(
            r#"[guardrails.p]
            scanners = [{ type = "data_exfil", action = "approve" },
                        { type = "pii", action = "log" }]"#,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_log.contains("'p'") && err_log.contains("pii"),
            "{err_log}"
        );
    }

    #[test]
    fn approve_alongside_masked_or_blocked_secrets_and_pii_passes() {
        check(
            r#"[guardrails.p]
            scanners = [{ type = "role_override", action = "approve" },
                        { type = "secrets", action = "mask" },
                        { type = "pii", action = "block" }]"#,
        )
        .unwrap();
        // Explicit "block" on secrets, and explicit "mask" on pii, both
        // safe too.
        check(
            r#"[guardrails.p]
            scanners = [{ type = "role_override", action = "approve" },
                        { type = "secrets", action = "block" },
                        { type = "pii", action = "mask" }]"#,
        )
        .unwrap();
    }

    #[test]
    fn classifier_route_must_exist_and_have_a_typesafe_leg() {
        let base = |route: &str| {
            format!(
                "[guardrails.p]\nscanners = []\n[guardrails.p.classifier]\nroute = \"{route}\"\n\
                 [guardrails.p.classifier.questions.q]\ninstructions = \"x\"\nthreshold = 0.5"
            )
        };
        check(&base("guard-classifier")).unwrap();
        assert!(check(&base("missing"))
            .unwrap_err()
            .to_string()
            .contains("missing"));
        assert!(check(&base("fast"))
            .unwrap_err()
            .to_string()
            .contains("typesafe"));
    }

    #[test]
    fn classifier_threshold_range_action_and_questions_are_checked() {
        let q = |body: &str| {
            format!(
                "[guardrails.p]\nscanners = []\n[guardrails.p.classifier]\nroute = \"guard-classifier\"\n{body}"
            )
        };
        let bad_threshold =
            q("[guardrails.p.classifier.questions.q]\ninstructions = \"x\"\nthreshold = 1.5");
        assert!(check(&bad_threshold)
            .unwrap_err()
            .to_string()
            .contains("threshold"));
        let mask = q("[guardrails.p.classifier.questions.q]\ninstructions = \"x\"\nthreshold = 0.5\naction = \"mask\"");
        assert!(check(&mask).unwrap_err().to_string().contains("mask"));
        let none = q("questions = {}");
        assert!(check(&none).unwrap_err().to_string().contains("questions"));
    }

    #[test]
    fn a2a_policy_refs_validate_under_required_and_optional() {
        let strict = cfg("[guardrails.strict]\nscanners = []");

        // Empty agent policy list passes even when guardrails is None under Required.
        assert!(validate_a2a_policy_refs(
            GuardrailsMode::Required,
            "guardrails.toml",
            None,
            std::iter::empty(),
        )
        .is_ok());

        // Agent naming a policy when guardrails is None fails under Required, passes under Optional.
        let err_missing_file = validate_a2a_policy_refs(
            GuardrailsMode::Required,
            "guardrails.toml",
            None,
            [("ghg-agent", "strict")],
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_missing_file.contains("guardrails file 'guardrails.toml' not found")
                && err_missing_file.contains("SYNAPSE_GUARDRAILS=optional"),
            "{err_missing_file}"
        );
        assert!(validate_a2a_policy_refs(
            GuardrailsMode::Optional,
            "guardrails.toml",
            None,
            [("ghg-agent", "strict")],
        )
        .is_ok());

        // Undefined policy fails under Required naming the a2a agent and policy, passes under Optional.
        let err_undef = validate_a2a_policy_refs(
            GuardrailsMode::Required,
            "guardrails.toml",
            Some(&strict),
            [("ok-agent", "strict"), ("bad-agent", "nonexistent")],
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_undef.contains("a2a agent 'bad-agent' names undefined policy 'nonexistent'")
                && err_undef.contains("in 'guardrails.toml'"),
            "{err_undef}"
        );
        assert!(validate_a2a_policy_refs(
            GuardrailsMode::Optional,
            "guardrails.toml",
            Some(&strict),
            [("bad-agent", "nonexistent")],
        )
        .is_ok());

        // All defined policies pass under Required.
        assert!(validate_a2a_policy_refs(
            GuardrailsMode::Required,
            "guardrails.toml",
            Some(&strict),
            [("ok-agent", "strict")],
        )
        .is_ok());
    }

    #[cfg(feature = "server")]
    #[test]
    fn validate_a2a_policies_checks_seed_file() {
        let strict = cfg("[guardrails.strict]\nscanners = []");
        assert!(validate_a2a_policies(GuardrailsMode::Required, "g.toml", None, None).is_ok());

        let no_policy_seed = synapse_a2a::parse_seed_toml(
            r#"
            [[a2a_agents]]
            id = "ghg"
            name = "GHG"
            description = "d"
            endpoint_url = "http://p/a2a"
            card_url = "http://p/card.json"
            "#,
        )
        .unwrap();
        assert!(validate_a2a_policies(
            GuardrailsMode::Required,
            "g.toml",
            None,
            Some(&no_policy_seed),
        )
        .is_ok());

        let seed_with_undef = synapse_a2a::parse_seed_toml(
            r#"
            [[a2a_agents]]
            id = "ghg"
            name = "GHG"
            description = "d"
            endpoint_url = "http://p/a2a"
            card_url = "http://p/card.json"
            policy = "missing_pol"
            "#,
        )
        .unwrap();
        let err = validate_a2a_policies(
            GuardrailsMode::Required,
            "g.toml",
            Some(&strict),
            Some(&seed_with_undef),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("a2a agent 'ghg' names undefined policy 'missing_pol'"),
            "{err}"
        );
        assert!(validate_a2a_policies(
            GuardrailsMode::Optional,
            "g.toml",
            Some(&strict),
            Some(&seed_with_undef),
        )
        .is_ok());

        let seed_ok = synapse_a2a::parse_seed_toml(
            r#"
            [[a2a_agents]]
            id = "ghg"
            name = "GHG"
            description = "d"
            endpoint_url = "http://p/a2a"
            card_url = "http://p/card.json"
            policy = "strict"
            "#,
        )
        .unwrap();
        assert!(validate_a2a_policies(
            GuardrailsMode::Required,
            "g.toml",
            Some(&strict),
            Some(&seed_ok),
        )
        .is_ok());
    }

    #[test]
    fn mcp_policy_refs_validate_under_required_and_optional() {
        let strict = cfg("[guardrails.strict]\nscanners = []");

        // Empty server policy list passes even when guardrails is None under Required.
        assert!(validate_mcp_policy_refs(
            GuardrailsMode::Required,
            "guardrails.toml",
            None,
            std::iter::empty(),
        )
        .is_ok());

        // Whitespace-only policy names are ignored.
        assert!(validate_mcp_policy_refs(
            GuardrailsMode::Required,
            "guardrails.toml",
            None,
            [("erp", "   ")],
        )
        .is_ok());

        // Server naming a policy when guardrails is None fails under Required, passes under Optional.
        let err_missing_file = validate_mcp_policy_refs(
            GuardrailsMode::Required,
            "guardrails.toml",
            None,
            [("erp", "strict")],
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_missing_file.contains("guardrails file 'guardrails.toml' not found")
                && err_missing_file.contains("SYNAPSE_GUARDRAILS=optional"),
            "{err_missing_file}"
        );
        assert!(validate_mcp_policy_refs(
            GuardrailsMode::Optional,
            "guardrails.toml",
            None,
            [("erp", "strict")],
        )
        .is_ok());

        // Undefined policy fails under Required naming the mcp server and policy, passes under Optional.
        let err_undef = validate_mcp_policy_refs(
            GuardrailsMode::Required,
            "guardrails.toml",
            Some(&strict),
            [("ok-mcp", "strict"), ("bad-mcp", "nonexistent")],
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_undef.contains("mcp server 'bad-mcp' names undefined policy 'nonexistent'")
                && err_undef.contains("in 'guardrails.toml'"),
            "{err_undef}"
        );
        assert!(validate_mcp_policy_refs(
            GuardrailsMode::Optional,
            "guardrails.toml",
            Some(&strict),
            [("bad-mcp", "nonexistent")],
        )
        .is_ok());

        // All defined policies pass under Required.
        assert!(validate_mcp_policy_refs(
            GuardrailsMode::Required,
            "guardrails.toml",
            Some(&strict),
            [("ok-mcp", "strict")],
        )
        .is_ok());
    }

    #[cfg(feature = "server")]
    #[test]
    fn validate_mcp_policies_checks_seed_file() {
        let strict = cfg("[guardrails.strict]\nscanners = []");
        assert!(validate_mcp_policies(GuardrailsMode::Required, "g.toml", None, None).is_ok());

        let no_policy_seed = synapse_mcp::parse_seed_toml_with_env(
            r#"
            [[mcp_servers]]
            name = "erp"
            url = "https://erp.internal/mcp"
            "#,
            &std::collections::HashMap::new(),
        )
        .unwrap();
        assert!(validate_mcp_policies(
            GuardrailsMode::Required,
            "g.toml",
            None,
            Some(&no_policy_seed),
        )
        .is_ok());

        let seed_with_undef = synapse_mcp::parse_seed_toml_with_env(
            r#"
            [[mcp_servers]]
            name = "erp"
            url = "https://erp.internal/mcp"
            policy = "missing_pol"
            "#,
            &std::collections::HashMap::new(),
        )
        .unwrap();
        let err = validate_mcp_policies(
            GuardrailsMode::Required,
            "g.toml",
            Some(&strict),
            Some(&seed_with_undef),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("mcp server 'erp' names undefined policy 'missing_pol'"),
            "{err}"
        );
        assert!(validate_mcp_policies(
            GuardrailsMode::Optional,
            "g.toml",
            Some(&strict),
            Some(&seed_with_undef),
        )
        .is_ok());

        let seed_ok = synapse_mcp::parse_seed_toml_with_env(
            r#"
            [[mcp_servers]]
            name = "erp"
            url = "https://erp.internal/mcp"
            policy = "strict"
            "#,
            &std::collections::HashMap::new(),
        )
        .unwrap();
        assert!(validate_mcp_policies(
            GuardrailsMode::Required,
            "g.toml",
            Some(&strict),
            Some(&seed_ok),
        )
        .is_ok());
    }

    #[test]
    fn model_armor_static_validation_accepts_valid_and_rejects_invalid_configs() {
        // Short template without project/location is statically valid (resolved at wiring time).
        check(
            r#"[guardrails.ma]
            scanners = []
            [guardrails.ma.model_armor]
            template = "enterprise-v1""#,
        )
        .unwrap();

        // Full resource template with matching project/location is valid.
        check(
            r#"[guardrails.ma]
            scanners = []
            [guardrails.ma.model_armor]
            template = "projects/my-proj/locations/us-central1/templates/t1"
            project = "my-proj"
            location = "us-central1"
            endpoint = "https://modelarmor.us-central1.rep.googleapis.com"
            timeout_ms = 60000
            stream_chunk_chars = 64"#,
        )
        .unwrap();

        for (bad_toml, expected_substr) in [
            (
                "[guardrails.ma]\nscanners = []\n[guardrails.ma.model_armor]\ntemplate = \"t1\"\ntimeout_ms = 0",
                "timeout_ms",
            ),
            (
                "[guardrails.ma]\nscanners = []\n[guardrails.ma.model_armor]\ntemplate = \"t1\"\ntimeout_ms = 60001",
                "timeout_ms",
            ),
            (
                "[guardrails.ma]\nscanners = []\n[guardrails.ma.model_armor]\ntemplate = \"t1\"\nstream_chunk_chars = 63",
                "stream_chunk_chars",
            ),
            (
                "[guardrails.ma]\nscanners = []\n[guardrails.ma.model_armor]\ntemplate = \"   \"",
                "template",
            ),
            (
                "[guardrails.ma]\nscanners = []\n[guardrails.ma.model_armor]\ntemplate = \"projects/p1/templates/t1\"",
                "template",
            ),
            (
                "[guardrails.ma]\nscanners = []\n[guardrails.ma.model_armor]\ntemplate = \"projects/p1/locations/GLOBAL/templates/t1\"",
                "global",
            ),
            (
                "[guardrails.ma]\nscanners = []\n[guardrails.ma.model_armor]\ntemplate = \"t1\"\nlocation = \"Global\"",
                "global",
            ),
            (
                "[guardrails.ma]\nscanners = []\n[guardrails.ma.model_armor]\ntemplate = \"projects/p1/locations/us-central1/templates/t1\"\nproject = \"other-proj\"",
                "other-proj",
            ),
            (
                "[guardrails.ma]\nscanners = []\n[guardrails.ma.model_armor]\ntemplate = \"projects/p1/locations/us-central1/templates/t1\"\nlocation = \"europe-west4\"",
                "europe-west4",
            ),
            (
                "[guardrails.ma]\nscanners = []\n[guardrails.ma.model_armor]\ntemplate = \"t1\"\nendpoint = \"ftp://example.com\"",
                "http",
            ),
            (
                "[guardrails.ma]\nscanners = []\n[guardrails.ma.model_armor]\ntemplate = \"t1\"\nendpoint = \"https://user:pass@example.com\"",
                "userinfo",
            ),
            (
                "[guardrails.ma]\nscanners = []\n[guardrails.ma.model_armor]\ntemplate = \"t1\"\nendpoint = \"https://example.com#frag\"",
                "fragment",
            ),
            (
                "[guardrails.ma]\nscanners = []\n[guardrails.ma.model_armor]\ntemplate = \"t1\"\nendpoint = \"https://example.com\\\\bad\"",
                "backslash",
            ),
        ] {
            let err = check(bad_toml)
                .expect_err(&format!("expected error for:\n{bad_toml}"))
                .to_string();
            assert!(
                err.contains("'ma'") && err.to_ascii_lowercase().contains(&expected_substr.to_ascii_lowercase()),
                "expected `{expected_substr}` in error `{err}` for:\n{bad_toml}"
            );
        }
    }
}
