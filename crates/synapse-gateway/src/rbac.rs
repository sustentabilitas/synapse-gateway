//! Declarative default-deny RBAC policy engine (`config/access_policy.toml`)
//! governing MCP servers/tools and A2A peer agents.

use std::path::Path;

use anyhow::Context;
use serde::{Deserialize, Serialize};

use crate::config::AccessPolicyMode;
use crate::gateway::RequestCtx;

/// Effect of an [`AccessRule`] when its principal and resource matchers apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Effect {
    #[default]
    Allow,
    Deny,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct AccessPolicyFile {
    #[serde(default)]
    rules: Vec<AccessRuleConfig>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AccessRuleConfig {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub effect: Effect,
    #[serde(default)]
    pub agents: Option<Vec<String>>,
    #[serde(default)]
    pub tenants: Option<Vec<String>>,
    #[serde(default)]
    pub users: Option<Vec<String>>,
    #[serde(default)]
    pub scopes: Option<Vec<String>>,
    #[serde(default)]
    pub mcp: Option<Vec<McpTargetConfig>>,
    #[serde(default, alias = "a2aAgents")]
    pub a2a_agents: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct McpTargetConfig {
    pub server: String,
    pub tools: Vec<String>,
}

const MAX_SPIFFE_ID_LEN: usize = 2048;
const MAX_SPIFFE_TRUST_DOMAIN_LEN: usize = 255;

fn is_valid_spiffe_trust_domain(td: &str) -> bool {
    !td.is_empty()
        && td.len() <= MAX_SPIFFE_TRUST_DOMAIN_LEN
        && td.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'.' | b'_')
        })
}

fn is_valid_spiffe_path(path: &str) -> bool {
    !path.is_empty()
        && !path.ends_with('/')
        && path.split('/').all(|seg| {
            !seg.is_empty()
                && seg != "."
                && seg != ".."
                && seg
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'))
        })
}

fn is_valid_spiffe_path_glob(path_glob: &str) -> bool {
    !path_glob.is_empty()
        && !path_glob.ends_with('/')
        && path_glob.split('/').all(|seg| {
            !seg.is_empty()
                && seg != "."
                && seg != ".."
                && seg
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'*'))
        })
}

fn is_spiffe_like(candidate: &str) -> bool {
    candidate
        .as_bytes()
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"spiffe:"))
}

fn is_canonical_spiffe_id(candidate: &str) -> bool {
    if candidate.is_empty() || candidate.len() > MAX_SPIFFE_ID_LEN {
        return false;
    }
    let Some(rest) = candidate.strip_prefix("spiffe://") else {
        return false;
    };
    match rest.split_once('/') {
        None => is_valid_spiffe_trust_domain(rest),
        Some((td, path)) => is_valid_spiffe_trust_domain(td) && is_valid_spiffe_path(path),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AgentPattern {
    /// `"*"` — matches any non-empty `ctx.agent_id` (canonical SPIFFE ID if `spiffe:`-prefixed).
    Any,
    /// `"spiffe://<trust-domain>"` — exact SPIFFE trust-domain root match.
    SpiffeExact(String),
    /// `"spiffe://<trust-domain>/<path-glob>"` — requires exact `"spiffe://<trust-domain>/"`
    /// prefix and glob-matches `path_glob` against the non-empty remainder.
    SpiffePath {
        domain_prefix: String,
        path_glob: String,
    },
}

impl AgentPattern {
    fn parse(raw: &str, rule_label: &str) -> anyhow::Result<Self> {
        Self::parse_for("access policy rule", raw, rule_label)
    }

    pub(crate) fn parse_for(
        policy_kind: &str,
        raw: &str,
        rule_label: &str,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !raw.chars().any(char::is_control),
            "{policy_kind} {rule_label}: 'agents' pattern must not contain control characters"
        );
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            anyhow::bail!("{policy_kind} {rule_label}: 'agents' pattern must not be empty");
        }
        if trimmed == "*" {
            return Ok(Self::Any);
        }
        if trimmed.len() > MAX_SPIFFE_ID_LEN {
            anyhow::bail!(
                "{policy_kind} {rule_label}: 'agents' pattern exceeds {MAX_SPIFFE_ID_LEN} bytes"
            );
        }

        let Some(rest) = trimmed.strip_prefix("spiffe://") else {
            anyhow::bail!(
                "{policy_kind} {rule_label}: invalid 'agents' pattern '{trimmed}' (expected '*' or 'spiffe://<trust-domain>[/<path-glob>]')"
            );
        };

        match rest.split_once('/') {
            None => {
                if !is_valid_spiffe_trust_domain(rest) {
                    anyhow::bail!(
                        "{policy_kind} {rule_label}: invalid SPIFFE trust domain in 'agents' pattern '{trimmed}'"
                    );
                }
                Ok(Self::SpiffeExact(trimmed.to_string()))
            }
            Some((td, path_glob)) => {
                if !is_valid_spiffe_trust_domain(td) {
                    anyhow::bail!(
                        "{policy_kind} {rule_label}: invalid SPIFFE trust domain in 'agents' pattern '{trimmed}'"
                    );
                }
                if !is_valid_spiffe_path_glob(path_glob) {
                    anyhow::bail!(
                        "{policy_kind} {rule_label}: invalid SPIFFE workload path glob in 'agents' pattern '{trimmed}'"
                    );
                }
                Ok(Self::SpiffePath {
                    domain_prefix: format!("spiffe://{td}/"),
                    path_glob: path_glob.to_string(),
                })
            }
        }
    }

    pub(crate) fn matches(&self, candidate: &str) -> bool {
        if candidate.is_empty() {
            return false;
        }
        if is_spiffe_like(candidate) && !is_canonical_spiffe_id(candidate) {
            return false;
        }
        match self {
            Self::Any => true,
            Self::SpiffeExact(exact) => candidate == exact,
            Self::SpiffePath {
                domain_prefix,
                path_glob,
            } => candidate
                .strip_prefix(domain_prefix.as_str())
                .is_some_and(|rem| !rem.is_empty() && glob_match(path_glob, rem)),
        }
    }
}

/// Validated MCP server + tool glob target within an [`AccessRule`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpTarget {
    pub server: String,
    pub tools: Vec<String>,
}

/// Validated RBAC rule compiled from `[[rules]]` in `access_policy.toml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessRule {
    pub name: Option<String>,
    pub effect: Effect,
    agents: Option<Vec<AgentPattern>>,
    tenants: Option<Vec<String>>,
    users: Option<Vec<String>>,
    scopes: Option<Vec<String>>,
    pub mcp: Vec<McpTarget>,
    pub a2a_agents: Vec<String>,
}

impl AccessRule {
    fn from_config(idx: usize, cfg: AccessRuleConfig) -> anyhow::Result<Self> {
        let name = cfg
            .name
            .map(|n| n.trim().to_string())
            .filter(|n| !n.is_empty());
        let rule_label = match name.as_deref() {
            Some(n) => format!("'{n}'"),
            None => format!("#{idx}"),
        };

        let agents = parse_agent_patterns(cfg.agents, &rule_label)?;
        let tenants = parse_principal_globs(cfg.tenants, "tenants", &rule_label)?;
        let users = parse_principal_globs(cfg.users, "users", &rule_label)?;
        let scopes = parse_principal_globs(cfg.scopes, "scopes", &rule_label)?;

        let mut mcp = Vec::new();
        for (t_idx, target) in cfg.mcp.unwrap_or_default().into_iter().enumerate() {
            let server = target.server.trim();
            if server.is_empty() {
                anyhow::bail!(
                    "access policy rule {rule_label}: mcp[{t_idx}].server must not be empty"
                );
            }
            if target.tools.is_empty() {
                anyhow::bail!(
                    "access policy rule {rule_label}: mcp[{t_idx}].tools must not be empty"
                );
            }
            let mut tools = Vec::with_capacity(target.tools.len());
            for tool_pat in target.tools {
                let trimmed = tool_pat.trim();
                if trimmed.is_empty() {
                    anyhow::bail!(
                        "access policy rule {rule_label}: mcp[{t_idx}].tools pattern must not be empty"
                    );
                }
                tools.push(trimmed.to_string());
            }
            mcp.push(McpTarget {
                server: server.to_string(),
                tools,
            });
        }

        let mut a2a_agents = Vec::new();
        for raw_agent in cfg.a2a_agents.unwrap_or_default() {
            let trimmed = raw_agent.trim();
            if trimmed.is_empty() {
                anyhow::bail!(
                    "access policy rule {rule_label}: 'a2a_agents' pattern must not be empty"
                );
            }
            a2a_agents.push(trimmed.to_string());
        }

        if mcp.is_empty() && a2a_agents.is_empty() {
            anyhow::bail!(
                "access policy rule {rule_label} must specify at least one non-empty 'mcp' or 'a2a_agents' target"
            );
        }

        Ok(Self {
            name,
            effect: cfg.effect,
            agents,
            tenants,
            users,
            scopes,
            mcp,
            a2a_agents,
        })
    }

    fn matches_principal(&self, ctx: &RequestCtx, tenant: &str) -> bool {
        if let Some(ref agent_patterns) = self.agents {
            let Some(agent_id) = ctx
                .agent_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return false;
            };
            if !agent_patterns.iter().any(|p| p.matches(agent_id)) {
                return false;
            }
        }

        if let Some(ref tenant_patterns) = self.tenants {
            let tenant = tenant.trim();
            if tenant.is_empty() || !tenant_patterns.iter().any(|p| glob_match(p, tenant)) {
                return false;
            }
        }

        if let Some(ref user_patterns) = self.users {
            let Some(user) = ctx.user.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
                return false;
            };
            if !user_patterns.iter().any(|p| glob_match(p, user)) {
                return false;
            }
        }

        if let Some(ref scope_patterns) = self.scopes {
            let has_scope = ctx
                .scopes
                .iter()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .any(|scope| scope_patterns.iter().any(|p| glob_match(p, scope)));
            if !has_scope {
                return false;
            }
        }

        true
    }

    fn matches_a2a_agent(&self, agent_id: &str) -> bool {
        self.a2a_agents.iter().any(|p| glob_match(p, agent_id))
    }

    fn matches_mcp_tool(&self, server: &str, tool: &str) -> bool {
        self.mcp.iter().any(|target| {
            glob_match(&target.server, server) && target.tools.iter().any(|p| glob_match(p, tool))
        })
    }

    fn matches_mcp_server(&self, server: &str) -> bool {
        self.mcp
            .iter()
            .any(|target| glob_match(&target.server, server))
    }

    fn denies_all_mcp_tools(&self, server: &str) -> bool {
        self.mcp.iter().any(|target| {
            glob_match(&target.server, server)
                && target
                    .tools
                    .iter()
                    .any(|pat| !pat.is_empty() && pat.bytes().all(|b| b == b'*'))
        })
    }
}

fn parse_agent_patterns(
    raw: Option<Vec<String>>,
    rule_label: &str,
) -> anyhow::Result<Option<Vec<AgentPattern>>> {
    let Some(items) = raw else {
        return Ok(None);
    };
    if items.is_empty() {
        anyhow::bail!(
            "access policy rule {rule_label}: 'agents' must not be an empty list (omit 'agents' to match any caller)"
        );
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(AgentPattern::parse(&item, rule_label)?);
    }
    Ok(Some(out))
}

fn parse_principal_globs(
    raw: Option<Vec<String>>,
    field: &str,
    rule_label: &str,
) -> anyhow::Result<Option<Vec<String>>> {
    let Some(items) = raw else {
        return Ok(None);
    };
    if items.is_empty() {
        anyhow::bail!(
            "access policy rule {rule_label}: '{field}' must not be an empty list (omit '{field}' to match any caller)"
        );
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            anyhow::bail!("access policy rule {rule_label}: '{field}' pattern must not be empty");
        }
        out.push(trimmed.to_string());
    }
    Ok(Some(out))
}

/// Non-recursive two-pointer wildcard glob matcher (`*` matches 0 or more characters).
fn glob_match(pattern: &str, text: &str) -> bool {
    let pat = pattern.as_bytes();
    let txt = text.as_bytes();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti: usize = 0;

    while ti < txt.len() {
        if pi < pat.len() && pat[pi] == b'*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if pi < pat.len() && pat[pi] == txt[ti] {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }

    while pi < pat.len() && pat[pi] == b'*' {
        pi += 1;
    }

    pi == pat.len()
}

/// Compiled RBAC policy evaluated across MCP and A2A surfaces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessPolicy {
    enforcing: bool,
    rules: Vec<AccessRule>,
}

impl AccessPolicy {
    /// Non-enforcing policy (`is_enforcing() == false`) that permits all MCP and A2A access.
    pub fn permissive() -> Self {
        Self {
            enforcing: false,
            rules: Vec::new(),
        }
    }

    /// Parse and validate an enforcing default-deny [`AccessPolicy`] from TOML.
    pub fn from_toml_str(raw: &str) -> anyhow::Result<Self> {
        let parsed: AccessPolicyFile =
            toml::from_str(raw).context("invalid access policy TOML syntax")?;
        let mut rules = Vec::with_capacity(parsed.rules.len());
        for (idx, rule_cfg) in parsed.rules.into_iter().enumerate() {
            rules.push(AccessRule::from_config(idx, rule_cfg)?);
        }
        Ok(Self {
            enforcing: true,
            rules,
        })
    }

    /// Load an [`AccessPolicy`] from `path` according to [`AccessPolicyMode`].
    pub fn load(mode: AccessPolicyMode, path: impl AsRef<Path>) -> anyhow::Result<Self> {
        Self::from_file_and_extra_rules(mode, path, Vec::new())
    }

    /// Load an [`AccessPolicy`] from `path` and merge `extra_rules`. When
    /// `mode != Disabled` and either `path` exists or `!extra_rules.is_empty()`,
    /// builds an enforcing default-deny policy over `file_rules + extra_rules`.
    pub fn from_file_and_extra_rules(
        mode: AccessPolicyMode,
        path: impl AsRef<Path>,
        extra_rules: Vec<AccessRuleConfig>,
    ) -> anyhow::Result<Self> {
        let overlay = (!extra_rules.is_empty()).then_some(extra_rules);
        Self::from_file_and_overlay(mode, path, overlay)
    }

    /// Load an [`AccessPolicy`] from `path` and merge optional `overlay_rules`
    /// (e.g. `Some(rules)` when one or more Kubernetes `SynapseAccessPolicy` CRDs
    /// exist—even when `rules` is empty for default-deny lockdown—or `None` when
    /// no `SynapseAccessPolicy` CRDs are present).
    pub fn from_file_and_overlay(
        mode: AccessPolicyMode,
        path: impl AsRef<Path>,
        overlay_rules: Option<Vec<AccessRuleConfig>>,
    ) -> anyhow::Result<Self> {
        if mode == AccessPolicyMode::Disabled {
            return Ok(Self::permissive());
        }
        let path = path.as_ref();
        let file_rules = match std::fs::read_to_string(path) {
            Ok(raw) => {
                let parsed: AccessPolicyFile = toml::from_str(&raw)
                    .context("invalid access policy TOML syntax")
                    .with_context(|| format!("parsing access policy '{}'", path.display()))?;
                Some(parsed.rules)
            }
            Err(err) if is_truly_absent(path, &err) => None,
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("reading access policy '{}'", path.display()));
            }
        };

        match (file_rules, overlay_rules, mode) {
            (None, None, AccessPolicyMode::Optional) => {
                tracing::info!(
                    path = %path.display(),
                    "access policy file not found; running with permissive RBAC policy"
                );
                Ok(Self::permissive())
            }
            (None, None, AccessPolicyMode::Required) => anyhow::bail!(
                "access policy file '{}' not found; set SYNAPSE_ACCESS_POLICY_MODE=optional or disabled to run without an access policy",
                path.display()
            ),
            (None, None, AccessPolicyMode::Disabled) => Ok(Self::permissive()),
            (maybe_file_rules, maybe_overlay_rules, _) => {
                let combined: Vec<AccessRuleConfig> = maybe_file_rules
                    .unwrap_or_default()
                    .into_iter()
                    .chain(maybe_overlay_rules.unwrap_or_default())
                    .collect();
                let mut rules = Vec::with_capacity(combined.len());
                for (idx, rule_cfg) in combined.into_iter().enumerate() {
                    rules.push(AccessRule::from_config(idx, rule_cfg)?);
                }
                Ok(Self {
                    enforcing: true,
                    rules,
                })
            }
        }
    }

    /// Whether default-deny RBAC enforcement is active (`false` for [`Self::permissive`]).
    pub fn is_enforcing(&self) -> bool {
        self.enforcing
    }

    /// Compiled rules in this policy (empty when [`Self::permissive`] or when `rules = []`).
    pub fn rules(&self) -> &[AccessRule] {
        &self.rules
    }

    /// Evaluate whether `ctx` in `tenant` may discover or invoke A2A `agent_id`.
    pub fn allows_a2a_agent(&self, ctx: &RequestCtx, tenant: &str, agent_id: &str) -> bool {
        if !self.enforcing {
            return true;
        }
        let agent_id = agent_id.trim();
        if agent_id.is_empty() {
            return false;
        }
        let mut allowed = false;
        for rule in &self.rules {
            if !rule.matches_principal(ctx, tenant) {
                continue;
            }
            if rule.matches_a2a_agent(agent_id) {
                match rule.effect {
                    Effect::Deny => return false,
                    Effect::Allow => allowed = true,
                }
            }
        }
        allowed
    }

    /// Evaluate whether `ctx` in `tenant` may list or invoke `tool` on MCP `server`.
    pub fn allows_mcp_tool(
        &self,
        ctx: &RequestCtx,
        tenant: &str,
        server: &str,
        tool: &str,
    ) -> bool {
        if !self.enforcing {
            return true;
        }
        let server = server.trim();
        let tool = tool.trim();
        if server.is_empty() || tool.is_empty() {
            return false;
        }
        let mut allowed = false;
        for rule in &self.rules {
            if !rule.matches_principal(ctx, tenant) {
                continue;
            }
            if rule.matches_mcp_tool(server, tool) {
                match rule.effect {
                    Effect::Deny => return false,
                    Effect::Allow => allowed = true,
                }
            }
        }
        allowed
    }

    /// Evaluate whether `ctx` in `tenant` may discover MCP `server` or call `tools/list` on it.
    pub fn allows_mcp_server(&self, ctx: &RequestCtx, tenant: &str, server: &str) -> bool {
        if !self.enforcing {
            return true;
        }
        let server = server.trim();
        if server.is_empty() {
            return false;
        }
        let mut allowed = false;
        for rule in &self.rules {
            if !rule.matches_principal(ctx, tenant) {
                continue;
            }
            match rule.effect {
                Effect::Deny if rule.denies_all_mcp_tools(server) => return false,
                Effect::Allow if rule.matches_mcp_server(server) => allowed = true,
                _ => {}
            }
        }
        allowed
    }
}

fn is_truly_absent(path: &Path, read_err: &std::io::Error) -> bool {
    read_err.kind() == std::io::ErrorKind::NotFound
        && matches!(
            std::fs::symlink_metadata(path),
            Err(ref meta_err) if meta_err.kind() == std::io::ErrorKind::NotFound
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn ctx(agent_id: Option<&str>, user: Option<&str>, scopes: &[&str]) -> RequestCtx {
        RequestCtx {
            agent_id: agent_id.map(str::to_string),
            user: user.map(str::to_string),
            scopes: scopes.iter().map(|s| (*s).to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn permissive_policy_is_non_enforcing_and_allows_everything() {
        let p = AccessPolicy::permissive();
        assert!(!p.is_enforcing());
        assert!(p.rules().is_empty());

        let anon = RequestCtx::default();
        assert!(p.allows_a2a_agent(&anon, "", "invoice-agent"));
        assert!(p.allows_mcp_server(&anon, "unattributed", "erp"));
        assert!(p.allows_mcp_tool(&anon, "unattributed", "erp", "delete_invoice"));
    }

    #[test]
    fn empty_toml_policy_is_enforcing_and_default_denies_everything() {
        for raw in ["", "rules = []\n"] {
            let p = AccessPolicy::from_toml_str(raw).unwrap();
            assert!(p.is_enforcing());
            assert!(p.rules().is_empty());

            let caller = ctx(
                Some("spiffe://prod.acme/ns/fin/sa/bot"),
                Some("alice@acme.com"),
                &["mcp:erp:read", "a2a:invoke"],
            );
            assert!(!p.allows_a2a_agent(&caller, "acme", "invoice-agent"));
            assert!(!p.allows_mcp_server(&caller, "acme", "erp"));
            assert!(!p.allows_mcp_tool(&caller, "acme", "erp", "get_invoice"));
        }
    }

    #[test]
    fn spiffe_agent_matching_enforces_exact_trust_domain_boundary() {
        let policy = AccessPolicy::from_toml_str(
            r#"
            [[rules]]
            name = "fin-workload-glob"
            agents = ["spiffe://prod.acme/ns/fin/sa/*"]
            a2a_agents = ["invoice-agent"]
            mcp = [{ server = "erp", tools = ["get_*"] }]

            [[rules]]
            name = "exact-domain-root"
            agents = ["spiffe://root.acme"]
            a2a_agents = ["root-agent"]
            "#,
        )
        .unwrap();

        let valid_bot = ctx(Some("spiffe://prod.acme/ns/fin/sa/bot-1"), None, &[]);
        assert!(policy.allows_a2a_agent(&valid_bot, "acme", "invoice-agent"));
        assert!(policy.allows_mcp_tool(&valid_bot, "acme", "erp", "get_ledger"));

        let nested_bot = ctx(Some("spiffe://prod.acme/ns/fin/sa/team-a/bot-2"), None, &[]);
        assert!(policy.allows_a2a_agent(&nested_bot, "acme", "invoice-agent"));

        // Trust-domain prefix spoof MUST NOT match `spiffe://prod.acme/...`!
        let evil_domain = ctx(Some("spiffe://prod.acme.evil/ns/fin/sa/bot-1"), None, &[]);
        assert!(!policy.allows_a2a_agent(&evil_domain, "acme", "invoice-agent"));
        assert!(!policy.allows_mcp_tool(&evil_domain, "acme", "erp", "get_ledger"));

        // Different namespace within same trust domain MUST NOT match.
        let hr_bot = ctx(Some("spiffe://prod.acme/ns/hr/sa/bot-1"), None, &[]);
        assert!(!policy.allows_a2a_agent(&hr_bot, "acme", "invoice-agent"));

        // Missing or empty agent_id MUST NOT match.
        assert!(!policy.allows_a2a_agent(&ctx(None, None, &[]), "acme", "invoice-agent"));
        assert!(!policy.allows_a2a_agent(&ctx(Some(""), None, &[]), "acme", "invoice-agent"));

        // Bare trust domain or trailing slash without workload path MUST NOT match `/ns/fin/sa/*`.
        let bare_prod = ctx(Some("spiffe://prod.acme"), None, &[]);
        assert!(!policy.allows_a2a_agent(&bare_prod, "acme", "invoice-agent"));

        // Exact `spiffe://root.acme` matches only `spiffe://root.acme`, not subpaths or evil suffixes.
        let exact_root = ctx(Some("spiffe://root.acme"), None, &[]);
        assert!(policy.allows_a2a_agent(&exact_root, "acme", "root-agent"));
        assert!(!policy.allows_a2a_agent(
            &ctx(Some("spiffe://root.acme/ns/x"), None, &[]),
            "acme",
            "root-agent"
        ));
        assert!(!policy.allows_a2a_agent(
            &ctx(Some("spiffe://root.acme.evil"), None, &[]),
            "acme",
            "root-agent"
        ));

        // Trust-domain wildcard `spiffe://acme/*` never matches `spiffe://acme.evil/x` or `spiffe://acme/`.
        let td_glob = AccessPolicy::from_toml_str(
            r#"
            [[rules]]
            agents = ["spiffe://acme/*"]
            a2a_agents = ["acme-only"]
            "#,
        )
        .unwrap();
        assert!(td_glob.allows_a2a_agent(
            &ctx(Some("spiffe://acme/ns/x"), None, &[]),
            "acme",
            "acme-only"
        ));
        assert!(!td_glob.allows_a2a_agent(
            &ctx(Some("spiffe://acme.evil/ns/x"), None, &[]),
            "acme",
            "acme-only"
        ));
        assert!(!td_glob.allows_a2a_agent(
            &ctx(Some("spiffe://acme/"), None, &[]),
            "acme",
            "acme-only"
        ));

        // Wildcard `agents = ["*"]` matches any non-empty agent_id, but still rejects None / "".
        let any_agent_policy = AccessPolicy::from_toml_str(
            r#"
            [[rules]]
            agents = ["*"]
            a2a_agents = ["public-agent"]
            "#,
        )
        .unwrap();
        assert!(any_agent_policy.allows_a2a_agent(
            &ctx(Some("spiffe://any.domain/ns/default/sa/w"), None, &[]),
            "acme",
            "public-agent"
        ));
        assert!(!any_agent_policy.allows_a2a_agent(&ctx(None, None, &[]), "acme", "public-agent"));
        assert!(!any_agent_policy.allows_a2a_agent(
            &ctx(Some(""), None, &[]),
            "acme",
            "public-agent"
        ));
    }

    #[test]
    fn multi_principal_dimensions_combine_with_logical_and() {
        let policy = AccessPolicy::from_toml_str(
            r#"
            [[rules]]
            name = "strict-four-way-principal"
            effect = "allow"
            agents = ["spiffe://prod.acme.internal/ns/finance/sa/*"]
            tenants = ["acme-*"]
            users = ["*@acme.com"]
            scopes = ["mcp:erp:read", "mcp:erp:admin"]
            mcp = [{ server = "erp", tools = ["get_*", "list_*"] }]
            a2a_agents = ["invoice-agent", "ghg-*"]
            "#,
        )
        .unwrap();

        let ok_caller = ctx(
            Some("spiffe://prod.acme.internal/ns/finance/sa/worker-1"),
            Some("cfo@acme.com"),
            &["openid", "mcp:erp:read"],
        );
        assert!(policy.allows_mcp_tool(&ok_caller, "acme-eu", "erp", "get_invoice"));
        assert!(policy.allows_mcp_tool(&ok_caller, "acme-us", "erp", "list_invoices"));
        assert!(policy.allows_a2a_agent(&ok_caller, "acme-eu", "ghg-calculator"));

        // Wrong tenant or empty tenant -> denied.
        assert!(!policy.allows_mcp_tool(&ok_caller, "globex", "erp", "get_invoice"));
        assert!(!policy.allows_mcp_tool(&ok_caller, "", "erp", "get_invoice"));

        // Wrong or missing agent -> denied.
        let wrong_agent = ctx(
            Some("spiffe://prod.acme.internal/ns/sales/sa/worker-1"),
            Some("cfo@acme.com"),
            &["mcp:erp:read"],
        );
        assert!(!policy.allows_mcp_tool(&wrong_agent, "acme-eu", "erp", "get_invoice"));
        let no_agent = ctx(None, Some("cfo@acme.com"), &["mcp:erp:read"]);
        assert!(!policy.allows_mcp_tool(&no_agent, "acme-eu", "erp", "get_invoice"));

        // Wrong or missing user -> denied.
        let wrong_user = ctx(
            Some("spiffe://prod.acme.internal/ns/finance/sa/worker-1"),
            Some("cfo@globex.com"),
            &["mcp:erp:read"],
        );
        assert!(!policy.allows_mcp_tool(&wrong_user, "acme-eu", "erp", "get_invoice"));
        let no_user = ctx(
            Some("spiffe://prod.acme.internal/ns/finance/sa/worker-1"),
            None,
            &["mcp:erp:read"],
        );
        assert!(!policy.allows_mcp_tool(&no_user, "acme-eu", "erp", "get_invoice"));

        // Missing required scope -> denied.
        let wrong_scopes = ctx(
            Some("spiffe://prod.acme.internal/ns/finance/sa/worker-1"),
            Some("cfo@acme.com"),
            &["openid", "profile"],
        );
        assert!(!policy.allows_mcp_tool(&wrong_scopes, "acme-eu", "erp", "get_invoice"));
        let empty_scopes = ctx(
            Some("spiffe://prod.acme.internal/ns/finance/sa/worker-1"),
            Some("cfo@acme.com"),
            &[""],
        );
        assert!(!policy.allows_mcp_tool(&empty_scopes, "acme-eu", "erp", "get_invoice"));
    }

    #[test]
    fn deny_overrides_allow_and_allows_mcp_server_handles_partial_vs_universal_deny() {
        let policy = AccessPolicy::from_toml_str(
            r#"
            [[rules]]
            name = "broad-erp-and-a2a-allow"
            effect = "allow"
            tenants = ["acme", "suspended-tenant"]
            mcp = [
              { server = "erp", tools = ["*"] },
              { server = "quarantined", tools = ["read_*"] },
            ]
            a2a_agents = ["*"]

            [[rules]]
            name = "block-destructive-tools-everywhere"
            effect = "deny"
            mcp = [
              { server = "*", tools = ["delete_*", "drop_*"] },
            ]
            a2a_agents = ["danger-*"]

            [[rules]]
            name = "block-quarantined-server-completely"
            effect = "deny"
            mcp = [
              { server = "quarantined", tools = ["*"] },
            ]

            [[rules]]
            name = "suspend-tenant-erp"
            effect = "deny"
            tenants = ["suspended-tenant"]
            mcp = [
              { server = "erp", tools = ["**"] },
            ]
            "#,
        )
        .unwrap();

        let caller = RequestCtx::default();

        // Partial tool deny on `erp`: allowed tools work, destructive tools are denied,
        // and server-level discovery (`allows_mcp_server`) remains true!
        assert!(policy.allows_mcp_server(&caller, "acme", "erp"));
        assert!(policy.allows_mcp_tool(&caller, "acme", "erp", "read_invoice"));
        assert!(!policy.allows_mcp_tool(&caller, "acme", "erp", "delete_invoice"));
        assert!(!policy.allows_mcp_tool(&caller, "acme", "erp", "drop_ledger"));

        // Unlisted server is denied for both discovery and invocation.
        assert!(!policy.allows_mcp_server(&caller, "acme", "github"));
        assert!(!policy.allows_mcp_tool(&caller, "acme", "github", "read_issue"));

        // Universal tool deny (`tools = ["*"]`) hides `quarantined` from server discovery too.
        assert!(!policy.allows_mcp_server(&caller, "acme", "quarantined"));
        assert!(!policy.allows_mcp_tool(&caller, "acme", "quarantined", "read_doc"));

        // Tenant-scoped universal tool deny (`tools = ["**"]`) hides `erp` only for `suspended-tenant`.
        assert!(!policy.allows_mcp_server(&caller, "suspended-tenant", "erp"));
        assert!(!policy.allows_mcp_tool(&caller, "suspended-tenant", "erp", "read_invoice"));

        // A2A deny overrides wildcard allow.
        assert!(policy.allows_a2a_agent(&caller, "acme", "invoice-agent"));
        assert!(!policy.allows_a2a_agent(&caller, "acme", "danger-bot"));

        // Empty target identifiers never match wildcard rules when enforcing.
        assert!(!policy.allows_a2a_agent(&caller, "acme", ""));
        assert!(!policy.allows_mcp_server(&caller, "acme", ""));
        assert!(!policy.allows_mcp_tool(&caller, "acme", "erp", ""));
        assert!(!policy.allows_mcp_tool(&caller, "acme", "", "read_invoice"));
    }

    #[test]
    fn rejects_unknown_fields_empty_principals_invalid_spiffe_and_targetless_rules() {
        let invalid_cases: &[(&str, &str)] = &[
            (r#"unknown = true"#, "unknown field `unknown`"),
            (
                r#"
                [[rules]]
                agent = ["*"]
                a2a_agents = ["invoice-agent"]
                "#,
                "unknown field `agent`",
            ),
            (
                r#"
                [[rules]]
                mcp = [{ server = "erp", tool = ["*"] }]
                "#,
                "unknown field `tool`",
            ),
            (
                r#"
                [[rules]]
                tenants = []
                a2a_agents = ["invoice-agent"]
                "#,
                "'tenants' must not be an empty list",
            ),
            (
                r#"
                [[rules]]
                agents = []
                a2a_agents = ["invoice-agent"]
                "#,
                "'agents' must not be an empty list",
            ),
            (
                r#"
                [[rules]]
                users = []
                a2a_agents = ["invoice-agent"]
                "#,
                "'users' must not be an empty list",
            ),
            (
                r#"
                [[rules]]
                scopes = []
                a2a_agents = ["invoice-agent"]
                "#,
                "'scopes' must not be an empty list",
            ),
            (
                r#"
                [[rules]]
                tenants = ["   "]
                a2a_agents = ["invoice-agent"]
                "#,
                "'tenants' pattern must not be empty",
            ),
            (
                r#"
                [[rules]]
                a2a_agents = [""]
                "#,
                "'a2a_agents' pattern must not be empty",
            ),
            (
                r#"
                [[rules]]
                mcp = [{ server = "  ", tools = ["*"] }]
                "#,
                "mcp[0].server must not be empty",
            ),
            (
                r#"
                [[rules]]
                mcp = [{ server = "erp", tools = [" "] }]
                "#,
                "mcp[0].tools pattern must not be empty",
            ),
            (
                r#"
                [[rules]]
                agents = ["acme/*"]
                a2a_agents = ["invoice-agent"]
                "#,
                "invalid 'agents' pattern 'acme/*'",
            ),
            (
                r#"
                [[rules]]
                agents = ["http://acme/ns/fin"]
                a2a_agents = ["invoice-agent"]
                "#,
                "invalid 'agents' pattern 'http://acme/ns/fin'",
            ),
            (
                r#"
                [[rules]]
                agents = ["spiffe://"]
                a2a_agents = ["invoice-agent"]
                "#,
                "invalid SPIFFE trust domain",
            ),
            (
                r#"
                [[rules]]
                agents = ["spiffe:///ns/fin"]
                a2a_agents = ["invoice-agent"]
                "#,
                "invalid SPIFFE trust domain",
            ),
            (
                r#"
                [[rules]]
                agents = ["spiffe://acme*/ns/fin/*"]
                a2a_agents = ["invoice-agent"]
                "#,
                "invalid SPIFFE trust domain",
            ),
            (
                r#"
                [[rules]]
                agents = ["spiffe://acme/"]
                a2a_agents = ["invoice-agent"]
                "#,
                "invalid SPIFFE workload path glob",
            ),
            (
                r#"
                [[rules]]
                agents = ["spiffe://user@acme/ns/fin"]
                a2a_agents = ["invoice-agent"]
                "#,
                "invalid SPIFFE trust domain",
            ),
            (
                r#"
                [[rules]]
                agents = ["spiffe://acme?foo=1/ns/fin"]
                a2a_agents = ["invoice-agent"]
                "#,
                "invalid SPIFFE trust domain",
            ),
            (
                r#"
                [[rules]]
                name = "missing-targets"
                tenants = ["acme"]
                "#,
                "must specify at least one non-empty 'mcp' or 'a2a_agents' target",
            ),
            (
                r#"
                [[rules]]
                mcp = []
                "#,
                "must specify at least one non-empty 'mcp' or 'a2a_agents' target",
            ),
            (
                r#"
                [[rules]]
                a2a_agents = []
                "#,
                "must specify at least one non-empty 'mcp' or 'a2a_agents' target",
            ),
            (
                r#"
                [[rules]]
                mcp = [{ server = "erp", tools = [] }]
                "#,
                "mcp[0].tools must not be empty",
            ),
        ];

        for (idx, (raw, expected_substr)) in invalid_cases.iter().enumerate() {
            let err = AccessPolicy::from_toml_str(raw).unwrap_err();
            let full = format!("{err:#}");
            assert!(
                full.contains(expected_substr),
                "case #{idx} error '{full}' did not contain '{expected_substr}'\ninput:\n{raw}"
            );
        }
    }

    #[test]
    fn load_honors_disabled_optional_and_required_modes() {
        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("missing_policy.toml");
        let valid = dir.path().join("access_policy.toml");
        let invalid = dir.path().join("invalid_policy.toml");

        std::fs::write(
            &valid,
            r#"
            [[rules]]
            tenants = ["acme"]
            a2a_agents = ["invoice-agent"]
            "#,
        )
        .unwrap();
        std::fs::write(&invalid, "[[rules]]\nagent = [\"*\"]\n").unwrap();

        // Disabled always returns permissive, even if file is missing or invalid.
        let p_dis = AccessPolicy::load(AccessPolicyMode::Disabled, &missing).unwrap();
        assert!(!p_dis.is_enforcing());
        let p_dis_bad = AccessPolicy::load(AccessPolicyMode::Disabled, &invalid).unwrap();
        assert!(!p_dis_bad.is_enforcing());

        // Optional returns permissive when missing, enforces when present, and fails on invalid TOML.
        let p_opt_missing = AccessPolicy::load(AccessPolicyMode::Optional, &missing).unwrap();
        assert!(!p_opt_missing.is_enforcing());

        let p_opt_valid = AccessPolicy::load(AccessPolicyMode::Optional, &valid).unwrap();
        assert!(p_opt_valid.is_enforcing());
        assert!(p_opt_valid.allows_a2a_agent(&RequestCtx::default(), "acme", "invoice-agent"));
        assert!(!p_opt_valid.allows_a2a_agent(&RequestCtx::default(), "globex", "invoice-agent"));

        assert!(AccessPolicy::load(AccessPolicyMode::Optional, &invalid).is_err());

        // Required fails fast with clear message when missing, and enforces when present.
        let req_err = AccessPolicy::load(AccessPolicyMode::Required, &missing).unwrap_err();
        assert!(
            req_err.to_string().contains(
                "not found; set SYNAPSE_ACCESS_POLICY_MODE=optional or disabled to run without an access policy"
            ),
            "unexpected error: {req_err}"
        );

        let p_req_valid = AccessPolicy::load(AccessPolicyMode::Required, &valid).unwrap();
        assert!(p_req_valid.is_enforcing());
        assert!(p_req_valid.allows_a2a_agent(&RequestCtx::default(), "acme", "invoice-agent"));
    }

    #[test]
    fn load_fails_closed_on_directory_dangling_symlink_and_permission_denied() {
        let dir = TempDir::new().unwrap();

        // Directory target must fail closed in both Optional and Required (never "not found").
        let sub_dir = dir.path().join("policy_dir");
        std::fs::create_dir(&sub_dir).unwrap();
        assert!(AccessPolicy::load(AccessPolicyMode::Optional, &sub_dir).is_err());
        let dir_req_err = AccessPolicy::load(AccessPolicyMode::Required, &sub_dir).unwrap_err();
        assert!(
            !dir_req_err.to_string().contains("not found"),
            "directory error should report I/O failure, got: {dir_req_err:#}"
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::{symlink, PermissionsExt};

            // Broken / dangling symlink (e.g. broken Kubernetes ConfigMap mount) MUST fail closed
            // in Optional mode instead of silently degrading to permissive!
            let dangling = dir.path().join("dangling_policy.toml");
            symlink(dir.path().join("nonexistent_target.toml"), &dangling).unwrap();
            assert!(
                AccessPolicy::load(AccessPolicyMode::Optional, &dangling).is_err(),
                "dangling symlink in Optional mode must fail closed"
            );
            let sym_req_err =
                AccessPolicy::load(AccessPolicyMode::Required, &dangling).unwrap_err();
            assert!(
                !sym_req_err
                    .to_string()
                    .contains("set SYNAPSE_ACCESS_POLICY_MODE=optional"),
                "dangling symlink in Required mode must report broken symlink / I/O error, got: {sym_req_err:#}"
            );

            // Unsearchable parent directory (`0o000` -> PermissionDenied) MUST fail closed.
            let locked_dir = dir.path().join("locked");
            std::fs::create_dir(&locked_dir).unwrap();
            let locked_file = locked_dir.join("access_policy.toml");
            std::fs::write(
                &locked_file,
                "[[rules]]\na2a_agents = [\"invoice-agent\"]\n",
            )
            .unwrap();
            std::fs::set_permissions(&locked_dir, std::fs::Permissions::from_mode(0o000)).unwrap();

            // Skip assertion only when running as root (uid 0 bypasses 0o000 DAC checks).
            let perm_enforced = std::fs::read_to_string(&locked_file).is_err();
            let opt_res = AccessPolicy::load(AccessPolicyMode::Optional, &locked_file);
            let req_res = AccessPolicy::load(AccessPolicyMode::Required, &locked_file);

            // Always restore 0o700 before assertions so TempDir cleans up cleanly.
            std::fs::set_permissions(&locked_dir, std::fs::Permissions::from_mode(0o700)).unwrap();

            if perm_enforced {
                assert!(
                    opt_res.is_err(),
                    "PermissionDenied in Optional mode must fail closed"
                );
                let req_err = req_res.unwrap_err();
                assert!(
                    !req_err
                        .to_string()
                        .contains("set SYNAPSE_ACCESS_POLICY_MODE=optional"),
                    "PermissionDenied in Required mode must surface I/O error, got: {req_err:#}"
                );
            }
        }
    }

    #[test]
    fn canonical_spiffe_validation_prevents_malformed_ids_and_typos_from_evading_deny() {
        let policy = AccessPolicy::from_toml_str(
            r#"
            [[rules]]
            name = "allow-any-agent"
            effect = "allow"
            agents = ["*"]
            a2a_agents = ["invoice-agent"]

            [[rules]]
            name = "deny-acme-spiffe"
            effect = "deny"
            agents = ["spiffe://acme/*"]
            a2a_agents = ["invoice-agent"]
            "#,
        )
        .unwrap();

        // Non-SPIFFE workload identifiers (e.g. OIDC client_id / act.sub) match `agents = ["*"]`.
        assert!(policy.allows_a2a_agent(
            &ctx(Some("oidc-service-bot"), None, &[]),
            "acme",
            "invoice-agent"
        ));
        // Valid SPIFFE ID in another trust domain matches `allow = ["*"]`.
        assert!(policy.allows_a2a_agent(
            &ctx(Some("spiffe://partner.io/ns/fin/sa/bot"), None, &[]),
            "acme",
            "invoice-agent"
        ));
        // Valid SPIFFE ID in `acme` is caught by `deny = ["spiffe://acme/*"]`.
        assert!(!policy.allows_a2a_agent(
            &ctx(Some("spiffe://acme/ns/fin/sa/bot"), None, &[]),
            "acme",
            "invoice-agent"
        ));

        // Malformed `spiffe:` candidates MUST be rejected before matching `allow = ["*"]`!
        for bad_candidate in [
            "spiffe://acme/",
            "spiffe://acme//ns/x",
            "SPIFFE://acme/ns/x",
            "Spiffe://partner.io/ns/x",
            "spiffe://acme/ns/fin/sa/../hr/bot",
            "spiffe://partner.io/ns/./bot",
            "spiffe://partner.io:8443/ns/bot",
            "spiffe://PARTNER.IO/ns/bot",
            "spiffe:acme/ns/bot",
        ] {
            assert!(
                !policy.allows_a2a_agent(
                    &ctx(Some(bad_candidate), None, &[]),
                    "acme",
                    "invoice-agent"
                ),
                "malformed SPIFFE candidate '{bad_candidate}' must not match any rule"
            );
        }

        // Parse-time rejection of non-canonical SPIFFE patterns in `agents = [...]`.
        for bad_pattern in [
            "spiffe://ACME.INTERNAL/ns/fin/*",
            "spiffe://acme:8443/ns/fin/*",
            "spiffe://acme//ns/fin/*",
            "spiffe://acme/ns/fin/",
            "spiffe://acme/ns/../hr/*",
            "spiffe://acme/ns/./fin/*",
        ] {
            let raw = format!(
                "[[rules]]\nagents = [\"{bad_pattern}\"]\na2a_agents = [\"invoice-agent\"]\n"
            );
            assert!(
                AccessPolicy::from_toml_str(&raw).is_err(),
                "non-canonical pattern '{bad_pattern}' should be rejected at parse time"
            );
        }
    }

    #[test]
    fn principal_whitespace_is_trimmed_and_glob_match_handles_backtracking_wildcards() {
        let policy = AccessPolicy::from_toml_str(
            r#"
            [[rules]]
            agents = ["*"]
            tenants = ["*"]
            users = ["*"]
            scopes = ["*"]
            a2a_agents = ["invoice-agent"]
            "#,
        )
        .unwrap();

        // Whitespace-only values must NEVER satisfy `"*"`!
        assert!(!policy.allows_a2a_agent(
            &ctx(Some("   "), Some("alice"), &["read"]),
            "acme",
            "invoice-agent"
        ));
        assert!(!policy.allows_a2a_agent(
            &ctx(Some("oidc-bot"), Some(" \t "), &["read"]),
            "acme",
            "invoice-agent"
        ));
        assert!(!policy.allows_a2a_agent(
            &ctx(Some("oidc-bot"), Some("alice"), &["   ", "\t"]),
            "acme",
            "invoice-agent"
        ));
        assert!(!policy.allows_a2a_agent(
            &ctx(Some("oidc-bot"), Some("alice"), &["read"]),
            "   ",
            "invoice-agent"
        ));

        // Surrounding whitespace on valid values is trimmed before matching.
        let exact_policy = AccessPolicy::from_toml_str(
            r#"
            [[rules]]
            agents = ["spiffe://prod.acme/ns/fin/sa/bot"]
            tenants = ["acme"]
            users = ["alice@acme.com"]
            scopes = ["mcp:erp:read"]
            a2a_agents = ["invoice-agent"]
            "#,
        )
        .unwrap();
        assert!(exact_policy.allows_a2a_agent(
            &ctx(
                Some(" spiffe://prod.acme/ns/fin/sa/bot "),
                Some(" alice@acme.com "),
                &[" mcp:erp:read "],
            ),
            " acme ",
            "invoice-agent"
        ));

        // Linear-time wildcard backtracking cases on `glob_match`.
        assert!(glob_match("*a*b", "axxbxxb"));
        assert!(!glob_match("*a*b", "axxbxxc"));
        assert!(glob_match("**get_**invoice**", "get_paid_invoice"));
        assert!(glob_match("prefix*", "prefix"));
        assert!(glob_match("prefix*", "prefix_suffix"));
        assert!(!glob_match("prefix*", "pre_suffix"));
    }

    #[test]
    fn padded_targets_are_trimmed_before_matching_and_cannot_evade_deny_rules() {
        let policy = AccessPolicy::from_toml_str(
            r#"
            [[rules]]
            name = "allow-all"
            effect = "allow"
            mcp = [{ server = "*", tools = ["*"] }]
            a2a_agents = ["*"]

            [[rules]]
            name = "deny-destructive-or-restricted"
            effect = "deny"
            mcp = [
                { server = "erp", tools = ["delete_*"] },
                { server = "restricted_*", tools = ["*"] },
            ]
            a2a_agents = ["delete_*"]
            "#,
        )
        .unwrap();

        let caller = RequestCtx::default();

        // Padded tool name MUST NOT match `tools = ["*"]` while evading `tools = ["delete_*"]`.
        assert!(!policy.allows_mcp_tool(&caller, "acme", "erp", "delete_invoice"));
        assert!(!policy.allows_mcp_tool(&caller, "acme", "erp", " delete_invoice"));
        assert!(!policy.allows_mcp_tool(&caller, "acme", "erp", "delete_invoice "));
        assert!(!policy.allows_mcp_tool(&caller, "acme", " erp ", " delete_invoice "));

        // Padded server name MUST NOT evade `server = "restricted_*"` deny rule.
        assert!(!policy.allows_mcp_server(&caller, "acme", "restricted_hr"));
        assert!(!policy.allows_mcp_server(&caller, "acme", " restricted_hr "));
        assert!(!policy.allows_mcp_tool(&caller, "acme", " restricted_hr ", "read_profile"));

        // Padded A2A agent_id MUST NOT evade `a2a_agents = ["delete_*"]` deny rule.
        assert!(!policy.allows_a2a_agent(&caller, "acme", "delete_agent"));
        assert!(!policy.allows_a2a_agent(&caller, "acme", " delete_agent"));
        assert!(!policy.allows_a2a_agent(&caller, "acme", "delete_agent "));

        // Valid allowed targets with surrounding whitespace still match after trimming.
        assert!(policy.allows_mcp_tool(&caller, "acme", " erp ", " get_invoice "));
        assert!(policy.allows_mcp_server(&caller, "acme", " erp "));
        assert!(policy.allows_a2a_agent(&caller, "acme", " get_agent "));
    }

    #[test]
    fn from_file_and_extra_rules_merges_crd_rules_and_parses_camelcase_a2a_agents() {
        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("absent.toml");
        let file = dir.path().join("access_policy.toml");
        std::fs::write(
            &file,
            r#"
            [[rules]]
            tenants = ["acme"]
            mcp = [{ server = "erp", tools = ["get_*"] }]
            "#,
        )
        .unwrap();

        let crd_rule: AccessRuleConfig = serde_json::from_value(serde_json::json!({
            "name": "k8s-a2a-allow",
            "effect": "allow",
            "tenants": ["globex"],
            "a2aAgents": ["ghg-agent"]
        }))
        .unwrap();

        // Absent file + non-empty extra_rules in Optional mode activates default-deny enforcement!
        let k8s_only = AccessPolicy::from_file_and_extra_rules(
            AccessPolicyMode::Optional,
            &missing,
            vec![crd_rule.clone()],
        )
        .unwrap();
        assert!(k8s_only.is_enforcing());
        assert_eq!(k8s_only.rules().len(), 1);
        assert!(k8s_only.allows_a2a_agent(&RequestCtx::default(), "globex", "ghg-agent"));
        assert!(!k8s_only.allows_a2a_agent(&RequestCtx::default(), "acme", "ghg-agent"));

        // File + extra_rules combines both rule sets.
        let merged = AccessPolicy::from_file_and_extra_rules(
            AccessPolicyMode::Optional,
            &file,
            vec![crd_rule],
        )
        .unwrap();
        assert!(merged.is_enforcing());
        assert_eq!(merged.rules().len(), 2);
        assert!(merged.allows_mcp_tool(&RequestCtx::default(), "acme", "erp", "get_invoice"));
        assert!(merged.allows_a2a_agent(&RequestCtx::default(), "globex", "ghg-agent"));
    }
}
