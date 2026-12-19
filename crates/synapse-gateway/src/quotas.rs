//! Declarative, hot-reloadable rate limiting and rolling USD spend quotas
//! (`config/quotas.toml` + `SynapseQuotaPolicy` Kubernetes CRD) governing
//! Model, MCP, and A2A surfaces.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::error::GatewayError;
use crate::gateway::RequestCtx;
use crate::ledger::LedgerError;
use crate::rbac::AgentPattern;
use crate::telemetry::GatewayMetrics;

/// Default maximum number of live `(rule, scope, partition)` buckets retained in
/// [`QuotaTracker`] before least-recently-used eviction.
pub const MAX_QUOTA_BUCKETS: usize = 16_384;

const MAX_RULE_NAME_LEN: usize = 128;
const RING_SLOTS: usize = 60;
const HOURLY_SLOT_SECS: i64 = 60;
const DAILY_SLOT_SECS: i64 = 1_440;
const MONTHLY_SLOT_SECS: i64 = 43_200;
const TOKEN_EPS: f64 = 1e-9;

fn default_surfaces() -> Vec<QuotaSurface> {
    vec![QuotaSurface::Model, QuotaSurface::Mcp, QuotaSurface::A2a]
}

/// Startup and hot-reload loading mode for `SYNAPSE_QUOTAS_PATH` (`SYNAPSE_QUOTAS_MODE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum QuotasMode {
    Disabled,
    #[default]
    Optional,
    Required,
}

impl QuotasMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Optional => "optional",
            Self::Required => "required",
        }
    }

    pub fn from_env(env: &HashMap<String, String>) -> anyhow::Result<Self> {
        let Some(raw) = env
            .get("SYNAPSE_QUOTAS_MODE")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        else {
            return Ok(Self::Optional);
        };

        match raw.to_ascii_lowercase().as_str() {
            "disabled" => Ok(Self::Disabled),
            "optional" => Ok(Self::Optional),
            "required" => Ok(Self::Required),
            _ => anyhow::bail!("unknown SYNAPSE_QUOTAS_MODE '{raw}' (disabled|optional|required)"),
        }
    }
}

/// Partitioning scope for a quota rule (`scope_by`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum QuotaScope {
    #[default]
    Tenant,
    Agent,
    User,
    Global,
}

impl QuotaScope {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Tenant => "tenant",
            Self::Agent => "agent",
            Self::User => "user",
            Self::Global => "global",
        }
    }
}

/// Gateway surface governed by a quota rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum QuotaSurface {
    Model,
    Mcp,
    A2a,
}

impl QuotaSurface {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::Mcp => "mcp",
            Self::A2a => "a2a",
        }
    }

    const fn bit(self) -> u8 {
        match self {
            Self::Model => 1 << 0,
            Self::Mcp => 1 << 1,
            Self::A2a => 1 << 2,
        }
    }
}

/// Dimension reported in `synapse_quota_decisions_total` and [`QuotaRejection`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaDimension {
    Ok,
    Rpm,
    Tpm,
    Concurrent,
    HourlyUsd,
    DailyUsd,
    MonthlyUsd,
}

impl QuotaDimension {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Rpm => "rpm",
            Self::Tpm => "tpm",
            Self::Concurrent => "concurrent",
            Self::HourlyUsd => "hourly_usd",
            Self::DailyUsd => "daily_usd",
            Self::MonthlyUsd => "monthly_usd",
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct QuotasFile {
    #[serde(default)]
    quotas: Vec<QuotaRuleConfig>,
}

/// Declarative quota rule configuration deserialized from `[[quotas]]` in
/// `quotas.toml` or `spec.rules` in a `SynapseQuotaPolicy` Kubernetes CRD.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct QuotaRuleConfig {
    pub name: String,
    #[serde(default, alias = "scopeBy")]
    pub scope_by: QuotaScope,
    #[serde(default = "default_surfaces")]
    pub surfaces: Vec<QuotaSurface>,
    #[serde(default)]
    pub tenants: Option<Vec<String>>,
    #[serde(default)]
    pub agents: Option<Vec<String>>,
    #[serde(default)]
    pub users: Option<Vec<String>>,
    #[serde(default)]
    pub routes: Option<Vec<String>>,
    #[serde(default, alias = "mcpServers")]
    pub mcp_servers: Option<Vec<String>>,
    #[serde(default, alias = "a2aAgents")]
    pub a2a_agents: Option<Vec<String>>,
    #[serde(default, alias = "requestsPerMinute")]
    pub requests_per_minute: Option<u64>,
    #[serde(default, alias = "burstRequests")]
    pub burst_requests: Option<u64>,
    #[serde(default, alias = "maxConcurrent")]
    pub max_concurrent: Option<usize>,
    #[serde(default, alias = "tokensPerMinute")]
    pub tokens_per_minute: Option<u64>,
    #[serde(default, alias = "burstTokens")]
    pub burst_tokens: Option<u64>,
    #[serde(default, alias = "hourlyUsd")]
    pub hourly_usd: Option<f64>,
    #[serde(default, alias = "dailyUsd")]
    pub daily_usd: Option<f64>,
    #[serde(default, alias = "monthlyUsd")]
    pub monthly_usd: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PrincipalPattern {
    Any,
    Exact(String),
}

impl PrincipalPattern {
    fn parse(raw: &str, field: &str, rule_label: &str) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !raw.chars().any(char::is_control),
            "quota rule {rule_label}: '{field}' pattern must be non-empty without control characters"
        );
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            anyhow::bail!(
                "quota rule {rule_label}: '{field}' pattern must be non-empty without control characters"
            );
        }
        if trimmed == "*" {
            return Ok(Self::Any);
        }
        if trimmed.contains('*') {
            anyhow::bail!(
                "quota rule {rule_label}: invalid '{field}' pattern '{trimmed}' (expected '*' or exact value)"
            );
        }
        Ok(Self::Exact(trimmed.to_string()))
    }

    fn is_any(&self) -> bool {
        matches!(self, Self::Any)
    }

    fn matches(&self, value: &str) -> bool {
        if value.is_empty() {
            return false;
        }
        match self {
            Self::Any => true,
            Self::Exact(exact) => value == exact,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TargetPattern {
    Any,
    Exact(String),
    Prefix(String),
}

impl TargetPattern {
    fn parse(raw: &str, field: &str, rule_label: &str) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !raw.chars().any(char::is_control),
            "quota rule {rule_label}: '{field}' pattern must be non-empty without control characters"
        );
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            anyhow::bail!(
                "quota rule {rule_label}: '{field}' pattern must be non-empty without control characters"
            );
        }
        if trimmed == "*" {
            return Ok(Self::Any);
        }
        if let Some(prefix) = trimmed.strip_suffix('*') {
            if prefix.is_empty() || prefix.contains('*') {
                anyhow::bail!(
                    "quota rule {rule_label}: invalid '{field}' pattern '{trimmed}' (expected '*', exact value, or '<prefix>*')"
                );
            }
            return Ok(Self::Prefix(prefix.to_string()));
        }
        if trimmed.contains('*') {
            anyhow::bail!(
                "quota rule {rule_label}: invalid '{field}' pattern '{trimmed}' (expected '*', exact value, or '<prefix>*')"
            );
        }
        Ok(Self::Exact(trimmed.to_string()))
    }

    fn is_any(&self) -> bool {
        matches!(self, Self::Any)
    }

    fn matches_opt(&self, value: Option<&str>) -> bool {
        match self {
            Self::Any => true,
            Self::Exact(exact) => value
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_some_and(|v| v == exact),
            Self::Prefix(prefix) => value
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_some_and(|v| v.starts_with(prefix.as_str())),
        }
    }
}

fn is_valid_rule_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_RULE_NAME_LEN
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn parse_principal_patterns(
    raw: Option<Vec<String>>,
    field: &str,
    rule_label: &str,
) -> anyhow::Result<Option<Vec<PrincipalPattern>>> {
    let Some(items) = raw else {
        return Ok(None);
    };
    if items.is_empty() {
        anyhow::bail!(
            "quota rule {rule_label}: '{field}' must not be an empty list (omit '{field}' to match any caller)"
        );
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(PrincipalPattern::parse(&item, field, rule_label)?);
    }
    Ok(Some(out))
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
            "quota rule {rule_label}: 'agents' must not be an empty list (omit 'agents' to match any caller)"
        );
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(AgentPattern::parse_for("quota rule", &item, rule_label)?);
    }
    Ok(Some(out))
}

fn parse_target_patterns(
    raw: Option<Vec<String>>,
    field: &str,
    rule_label: &str,
) -> anyhow::Result<Option<Vec<TargetPattern>>> {
    let Some(items) = raw else {
        return Ok(None);
    };
    if items.is_empty() {
        anyhow::bail!(
            "quota rule {rule_label}: '{field}' must not be an empty list (omit '{field}' to match any target)"
        );
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(TargetPattern::parse(&item, field, rule_label)?);
    }
    Ok(Some(out))
}

fn validate_usd_field(val: Option<f64>, field: &str, rule_label: &str) -> anyhow::Result<()> {
    if let Some(v) = val {
        if !v.is_finite() || v <= 0.0 {
            anyhow::bail!(
                "quota rule {rule_label}: '{field}' must be a finite number > 0.0, got {v}"
            );
        }
    }
    Ok(())
}

fn is_specific_principal_list(patterns: &Option<Vec<PrincipalPattern>>) -> bool {
    patterns
        .as_ref()
        .is_some_and(|list| !list.iter().any(PrincipalPattern::is_any))
}

fn is_specific_target_list(patterns: &Option<Vec<TargetPattern>>) -> bool {
    patterns
        .as_ref()
        .is_some_and(|list| !list.iter().any(TargetPattern::is_any))
}

/// Validated, immutable quota rule compiled into a [`QuotaPolicy`].
#[derive(Debug, Clone, PartialEq)]
pub struct QuotaRule {
    pub name: String,
    pub scope_by: QuotaScope,
    pub surfaces: Vec<QuotaSurface>,
    surface_mask: u8,
    tenants: Option<Vec<PrincipalPattern>>,
    agents: Option<Vec<AgentPattern>>,
    users: Option<Vec<PrincipalPattern>>,
    routes: Option<Vec<TargetPattern>>,
    mcp_servers: Option<Vec<TargetPattern>>,
    a2a_agents: Option<Vec<TargetPattern>>,
    has_specific_target: bool,
    /// `(requests_per_minute, burst_requests)`
    rpm: Option<(u64, u64)>,
    max_concurrent: Option<usize>,
    /// `(tokens_per_minute, burst_tokens)`
    tpm: Option<(u64, u64)>,
    hourly_usd: Option<f64>,
    daily_usd: Option<f64>,
    monthly_usd: Option<f64>,
}

impl QuotaRule {
    fn from_config(cfg: QuotaRuleConfig) -> anyhow::Result<Self> {
        if !is_valid_rule_name(&cfg.name) {
            anyhow::bail!(
                "invalid quota rule name {:?} (expected 1..={MAX_RULE_NAME_LEN} ASCII [A-Za-z0-9._-] bytes, not '.' or '..')",
                cfg.name
            );
        }
        let rule_label = format!("'{}'", cfg.name);

        if cfg.surfaces.is_empty() {
            anyhow::bail!("quota rule {rule_label}: 'surfaces' must contain at least one surface");
        }
        let mut surfaces = Vec::with_capacity(cfg.surfaces.len());
        let mut surface_mask = 0u8;
        for surface in cfg.surfaces {
            if !surfaces.contains(&surface) {
                surface_mask |= surface.bit();
                surfaces.push(surface);
            }
        }

        let tenants = parse_principal_patterns(cfg.tenants, "tenants", &rule_label)?;
        let agents = parse_agent_patterns(cfg.agents, &rule_label)?;
        let users = parse_principal_patterns(cfg.users, "users", &rule_label)?;
        let routes = parse_target_patterns(cfg.routes, "routes", &rule_label)?;
        let mcp_servers = parse_target_patterns(cfg.mcp_servers, "mcp_servers", &rule_label)?;
        let a2a_agents = parse_target_patterns(cfg.a2a_agents, "a2a_agents", &rule_label)?;

        let rpm = match (cfg.requests_per_minute, cfg.burst_requests) {
            (Some(0), _) => {
                anyhow::bail!("quota rule {rule_label}: 'requests_per_minute' must be >= 1");
            }
            (None, Some(_)) => {
                anyhow::bail!(
                    "quota rule {rule_label}: 'burst_requests' requires 'requests_per_minute' to be set"
                );
            }
            (Some(_), Some(0)) => {
                anyhow::bail!("quota rule {rule_label}: 'burst_requests' must be >= 1");
            }
            (Some(r), maybe_burst) => Some((r, maybe_burst.unwrap_or(r))),
            (None, None) => None,
        };

        if cfg.max_concurrent == Some(0) {
            anyhow::bail!("quota rule {rule_label}: 'max_concurrent' must be >= 1");
        }

        let tpm = match (cfg.tokens_per_minute, cfg.burst_tokens) {
            (Some(0), _) => {
                anyhow::bail!("quota rule {rule_label}: 'tokens_per_minute' must be >= 1");
            }
            (None, Some(_)) => {
                anyhow::bail!(
                    "quota rule {rule_label}: 'burst_tokens' requires 'tokens_per_minute' to be set"
                );
            }
            (Some(_), Some(0)) => {
                anyhow::bail!("quota rule {rule_label}: 'burst_tokens' must be >= 1");
            }
            (Some(t), maybe_burst) => Some((t, maybe_burst.unwrap_or(t))),
            (None, None) => None,
        };

        validate_usd_field(cfg.hourly_usd, "hourly_usd", &rule_label)?;
        validate_usd_field(cfg.daily_usd, "daily_usd", &rule_label)?;
        validate_usd_field(cfg.monthly_usd, "monthly_usd", &rule_label)?;

        if rpm.is_none()
            && cfg.max_concurrent.is_none()
            && tpm.is_none()
            && cfg.hourly_usd.is_none()
            && cfg.daily_usd.is_none()
            && cfg.monthly_usd.is_none()
        {
            anyhow::bail!(
                "quota rule {rule_label} must configure at least one limit (requests_per_minute, max_concurrent, tokens_per_minute, hourly_usd, daily_usd, or monthly_usd)"
            );
        }

        let has_specific_target = is_specific_target_list(&routes)
            || is_specific_target_list(&mcp_servers)
            || is_specific_target_list(&a2a_agents);

        Ok(Self {
            name: cfg.name,
            scope_by: cfg.scope_by,
            surfaces,
            surface_mask,
            tenants,
            agents,
            users,
            routes,
            mcp_servers,
            a2a_agents,
            has_specific_target,
            rpm,
            max_concurrent: cfg.max_concurrent,
            tpm,
            hourly_usd: cfg.hourly_usd,
            daily_usd: cfg.daily_usd,
            monthly_usd: cfg.monthly_usd,
        })
    }

    fn matches(&self, check: &QuotaCheck<'_>, resolved_tenant: &str) -> bool {
        if (self.surface_mask & check.surface.bit()) == 0 {
            return false;
        }

        // Principal matchers combine with logical AND.
        if let Some(ref tenant_patterns) = self.tenants {
            if resolved_tenant.is_empty()
                || !tenant_patterns.iter().any(|p| p.matches(resolved_tenant))
            {
                return false;
            }
        }

        if let Some(ref agent_patterns) = self.agents {
            let Some(agent_id) = check
                .ctx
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

        if let Some(ref user_patterns) = self.users {
            let Some(user) = check
                .ctx
                .user
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return false;
            };
            if !user_patterns.iter().any(|p| p.matches(user)) {
                return false;
            }
        }

        // Surface target matchers: when a rule specifies one or more non-wildcard
        // target filters (e.g. `routes = ["gemini-pro"]` without `mcp_servers`),
        // surfaces without an explicit target filter do not match.
        let (surface_patterns, target_val) = match check.surface {
            QuotaSurface::Model => (&self.routes, check.target.route),
            QuotaSurface::Mcp => (&self.mcp_servers, check.target.mcp_server),
            QuotaSurface::A2a => (&self.a2a_agents, check.target.a2a_agent),
        };
        match surface_patterns {
            Some(patterns) => patterns.iter().any(|p| p.matches_opt(target_val)),
            None => !self.has_specific_target,
        }
    }

    /// Returns `true` only when this rule's USD window aligns with the unfiltered
    /// scope-level fleet aggregate in [`FleetSpendSnapshot`] (includes `Model`,
    /// has no specific route/server/agent target filter, and does not narrow
    /// orthogonal principal dimensions or bucket under `"_anonymous"`).
    fn can_use_fleet_spend(&self, partition: &str) -> bool {
        if self.has_specific_target {
            return false;
        }
        if (self.surface_mask & QuotaSurface::Model.bit()) == 0 {
            return false;
        }
        let has_specific_tenant = is_specific_principal_list(&self.tenants);
        match self.scope_by {
            QuotaScope::Global => {
                !has_specific_tenant && self.agents.is_none() && self.users.is_none()
            }
            QuotaScope::Tenant => self.agents.is_none() && self.users.is_none(),
            QuotaScope::Agent => {
                partition != "_anonymous" && !has_specific_tenant && self.users.is_none()
            }
            QuotaScope::User => {
                partition != "_anonymous" && !has_specific_tenant && self.agents.is_none()
            }
        }
    }
}

/// Immutable, validated quota policy stored inside [`crate::gateway::GatewaySnapshot`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct QuotaPolicy {
    enforcing: bool,
    rules: Vec<QuotaRule>,
}

impl QuotaPolicy {
    /// Non-enforcing empty quota policy (`is_enforcing() == false`).
    pub fn noop() -> Self {
        Self {
            enforcing: false,
            rules: Vec::new(),
        }
    }

    /// Compile an enforcing [`QuotaPolicy`] from validated rule configurations.
    pub fn from_configs(configs: Vec<QuotaRuleConfig>) -> anyhow::Result<Self> {
        let mut rules = Vec::with_capacity(configs.len());
        let mut seen_names = HashSet::with_capacity(configs.len());
        for cfg in configs {
            if !seen_names.insert(cfg.name.clone()) {
                anyhow::bail!("duplicate quota rule name {:?}", cfg.name);
            }
            rules.push(QuotaRule::from_config(cfg)?);
        }
        Ok(Self {
            enforcing: true,
            rules,
        })
    }

    /// Parse and validate an enforcing [`QuotaPolicy`] from TOML (`[[quotas]]`).
    pub fn from_toml_str(raw: &str) -> anyhow::Result<Self> {
        let parsed: QuotasFile = toml::from_str(raw).context("invalid quota policy TOML syntax")?;
        Self::from_configs(parsed.quotas)
    }

    /// Load a [`QuotaPolicy`] from `path` according to [`QuotasMode`].
    pub fn load(mode: QuotasMode, path: impl AsRef<Path>) -> anyhow::Result<Self> {
        Self::from_file_and_overlay(mode, path, None)
    }

    /// Load a [`QuotaPolicy`] from `path` and merge optional `overlay_rules`
    /// (e.g. `Some(rules)` when one or more Kubernetes `SynapseQuotaPolicy` CRDs
    /// exist, or `None` when no `SynapseQuotaPolicy` CRDs are present).
    pub fn from_file_and_overlay(
        mode: QuotasMode,
        path: impl AsRef<Path>,
        overlay_rules: Option<Vec<QuotaRuleConfig>>,
    ) -> anyhow::Result<Self> {
        if mode == QuotasMode::Disabled {
            return Ok(Self::noop());
        }
        let path = path.as_ref();
        let file_rules = match std::fs::read_to_string(path) {
            Ok(raw) => {
                let parsed: QuotasFile = toml::from_str(&raw)
                    .context("invalid quota policy TOML syntax")
                    .with_context(|| format!("parsing quota policy '{}'", path.display()))?;
                Some(parsed.quotas)
            }
            Err(err) if is_truly_absent(path, &err) => None,
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("reading quota policy '{}'", path.display()));
            }
        };

        match (file_rules, overlay_rules, mode) {
            (None, None, QuotasMode::Optional) => {
                tracing::info!(
                    path = %path.display(),
                    "quota policy file not found; running without rate limits or quotas"
                );
                Ok(Self::noop())
            }
            (None, None, QuotasMode::Required) => anyhow::bail!(
                "quota policy file '{}' not found; set SYNAPSE_QUOTAS_MODE=optional or disabled to run without a quota policy",
                path.display()
            ),
            (None, None, QuotasMode::Disabled) => Ok(Self::noop()),
            (maybe_file_rules, maybe_overlay_rules, _) => {
                let combined: Vec<QuotaRuleConfig> = maybe_file_rules
                    .unwrap_or_default()
                    .into_iter()
                    .chain(maybe_overlay_rules.unwrap_or_default())
                    .collect();
                Self::from_configs(combined)
            }
        }
    }

    pub fn is_enforcing(&self) -> bool {
        self.enforcing
    }

    pub fn rules_count(&self) -> usize {
        self.rules.len()
    }

    pub fn rules(&self) -> &[QuotaRule] {
        &self.rules
    }
}

fn is_truly_absent(path: &Path, read_err: &std::io::Error) -> bool {
    read_err.kind() == std::io::ErrorKind::NotFound
        && matches!(
            std::fs::symlink_metadata(path),
            Err(ref meta_err) if meta_err.kind() == std::io::ErrorKind::NotFound
        )
}

/// Target resource metadata inspected during [`QuotaTracker::acquire`].
#[derive(Debug, Clone, Copy, Default)]
pub struct QuotaTarget<'a> {
    pub route: Option<&'a str>,
    pub mcp_server: Option<&'a str>,
    pub a2a_agent: Option<&'a str>,
}

/// Per-request admission check input passed to [`QuotaTracker::acquire`].
#[derive(Debug, Clone, Copy)]
pub struct QuotaCheck<'a> {
    pub surface: QuotaSurface,
    pub default_tenant: &'a str,
    pub ctx: &'a RequestCtx,
    pub target: QuotaTarget<'a>,
    pub estimated_input_tokens: u64,
}

/// Rejection details returned when a quota rule blocks admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotaRejection {
    pub policy: String,
    pub dimension: QuotaDimension,
    pub retry_after_secs: u64,
    pub message: String,
}

impl QuotaRejection {
    pub fn is_budget_exceeded(&self) -> bool {
        matches!(
            self.dimension,
            QuotaDimension::HourlyUsd | QuotaDimension::DailyUsd | QuotaDimension::MonthlyUsd
        )
    }
}

impl From<QuotaRejection> for GatewayError {
    fn from(rej: QuotaRejection) -> Self {
        let is_budget = rej.is_budget_exceeded();
        GatewayError::RateLimited {
            policy: rej.policy,
            dimension: rej.dimension.as_str(),
            retry_after_secs: rej.retry_after_secs.max(1),
            is_budget,
            message: rej.message,
        }
    }
}

/// Rolling USD spend totals across 1h, 24h, and 30d windows.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct WindowSpend {
    pub hourly_usd: f64,
    pub daily_usd: f64,
    pub monthly_usd: f64,
}

/// Fleet-wide rolling USD spend snapshot fetched from a shared ledger backend.
#[derive(Debug, Clone, Default)]
pub struct FleetSpendSnapshot {
    pub global: WindowSpend,
    pub by_tenant: HashMap<String, WindowSpend>,
    pub by_agent: HashMap<String, WindowSpend>,
    pub by_user: HashMap<String, WindowSpend>,
}

/// Point-in-time snapshot of local cumulative USD spend per `(scope, partition)`,
/// captured immediately before querying [`SpendSource`] to prevent double-counting.
#[derive(Debug, Clone, Default)]
pub struct CumulativeSpendSnapshot {
    global: f64,
    by_tenant: HashMap<String, f64>,
    by_agent: HashMap<String, f64>,
    by_user: HashMap<String, f64>,
}

impl CumulativeSpendSnapshot {
    pub fn get(&self, scope: QuotaScope, partition: &str) -> f64 {
        match scope {
            QuotaScope::Global => self.global,
            QuotaScope::Tenant => self.by_tenant.get(partition).copied().unwrap_or(0.0),
            QuotaScope::Agent => self.by_agent.get(partition).copied().unwrap_or(0.0),
            QuotaScope::User => self.by_user.get(partition).copied().unwrap_or(0.0),
        }
    }
}

/// Shared spend aggregation source (implemented by `PostgresLedger` under `ledger-postgres`).
#[async_trait]
pub trait SpendSource: Send + Sync {
    async fn fetch_window_spend(
        &self,
        now: DateTime<Utc>,
    ) -> Result<FleetSpendSnapshot, LedgerError>;
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BucketKey {
    rule_name: String,
    scope: QuotaScope,
    partition: String,
}

#[derive(Debug, Clone, Copy)]
struct TokenBucket {
    available: f64,
    last_refill: Instant,
}

impl TokenBucket {
    fn new(burst: u64, now: Instant) -> Self {
        Self {
            available: burst as f64,
            last_refill: now,
        }
    }

    fn peek(&self, now: Instant, rate_per_min: u64, burst: u64) -> f64 {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        let rate_per_sec = (rate_per_min as f64) / 60.0;
        let max_burst = burst as f64;
        (self.available + elapsed * rate_per_sec).min(max_burst)
    }

    fn sync(&mut self, now: Instant, rate_per_min: u64, burst: u64) {
        self.available = self.peek(now, rate_per_min, burst);
        if now > self.last_refill {
            self.last_refill = now;
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct RollingWindow {
    slot_secs: i64,
    slots: [f64; RING_SLOTS],
    current_slot_id: Option<i64>,
}

impl RollingWindow {
    const fn new(slot_secs: i64) -> Self {
        Self {
            slot_secs,
            slots: [0.0; RING_SLOTS],
            current_slot_id: None,
        }
    }

    fn advance(&mut self, now_utc: DateTime<Utc>) {
        let target_slot = now_utc.timestamp().div_euclid(self.slot_secs);
        match self.current_slot_id {
            None => {
                self.current_slot_id = Some(target_slot);
            }
            Some(cur) if target_slot <= cur => {}
            Some(cur) if target_slot - cur >= RING_SLOTS as i64 => {
                self.slots = [0.0; RING_SLOTS];
                self.current_slot_id = Some(target_slot);
            }
            Some(cur) => {
                for s in (cur + 1)..=target_slot {
                    let idx = (s.rem_euclid(RING_SLOTS as i64)) as usize;
                    self.slots[idx] = 0.0;
                }
                self.current_slot_id = Some(target_slot);
            }
        }
    }

    fn peek_total(&self, now_utc: DateTime<Utc>) -> f64 {
        if self.current_slot_id.is_none() {
            return 0.0;
        }
        let mut copy = *self;
        copy.advance(now_utc);
        copy.slots.iter().sum()
    }

    fn record(&mut self, now_utc: DateTime<Utc>, amount_usd: f64) {
        self.advance(now_utc);
        if let Some(cur) = self.current_slot_id {
            let idx = (cur.rem_euclid(RING_SLOTS as i64)) as usize;
            self.slots[idx] += amount_usd;
        }
    }

    fn retry_after_secs(
        &self,
        now_utc: DateTime<Utc>,
        limit_usd: f64,
        effective_spend: f64,
        local_ring_spend: f64,
    ) -> u64 {
        let remote_excess = (effective_spend - local_ring_spend).max(0.0);
        if remote_excess >= limit_usd || self.current_slot_id.is_none() {
            return (self.slot_secs as u64).max(1);
        }

        let mut copy = *self;
        copy.advance(now_utc);
        let epoch = now_utc.timestamp();
        let target_slot = epoch.div_euclid(self.slot_secs);
        let anchor_slot = copy
            .current_slot_id
            .map_or(target_slot, |cur| target_slot.max(cur));
        let mut running = local_ring_spend;

        for k in 1..=(RING_SLOTS as i64) {
            let expiring_idx = ((anchor_slot + k).rem_euclid(RING_SLOTS as i64)) as usize;
            running = (running - copy.slots[expiring_idx]).max(0.0);
            if remote_excess + running < limit_usd {
                let boundary_epoch = (anchor_slot + k) * self.slot_secs;
                return (boundary_epoch - epoch).max(1) as u64;
            }
        }

        ((RING_SLOTS as i64 * self.slot_secs).max(1)) as u64
    }
}

#[derive(Debug, Clone)]
struct BucketState {
    rpm_bucket: Option<TokenBucket>,
    tpm_bucket: Option<TokenBucket>,
    in_flight: usize,
    hourly: RollingWindow,
    daily: RollingWindow,
    monthly: RollingWindow,
    last_touched_seq: u64,
}

impl BucketState {
    fn new(seq: u64) -> Self {
        Self {
            rpm_bucket: None,
            tpm_bucket: None,
            in_flight: 0,
            hourly: RollingWindow::new(HOURLY_SLOT_SECS),
            daily: RollingWindow::new(DAILY_SLOT_SECS),
            monthly: RollingWindow::new(MONTHLY_SLOT_SECS),
            last_touched_seq: seq,
        }
    }
}

#[derive(Debug, Default)]
struct AppliedFleetSync {
    fleet: FleetSpendSnapshot,
    baseline: CumulativeSpendSnapshot,
}

#[derive(Debug, Default)]
struct CumulativeSpendTracker {
    global: f64,
    by_tenant: HashMap<String, (f64, u64)>,
    by_agent: HashMap<String, (f64, u64)>,
    by_user: HashMap<String, (f64, u64)>,
}

fn add_bounded_cumulative(
    map: &mut HashMap<String, (f64, u64)>,
    max_entries: usize,
    partition: &str,
    cost_usd: f64,
    seq: u64,
) {
    if partition.is_empty() || partition == "_anonymous" {
        return;
    }
    if let Some((spend, last_seq)) = map.get_mut(partition) {
        *spend += cost_usd;
        *last_seq = seq;
        return;
    }
    if map.len() >= max_entries {
        if let Some(victim) = map
            .iter()
            .min_by_key(|(_, (_, s))| *s)
            .map(|(k, _)| k.clone())
        {
            map.remove(&victim);
        }
    }
    map.insert(partition.to_string(), (cost_usd, seq));
}

#[derive(Debug)]
struct QuotaTrackerState {
    max_buckets: usize,
    touch_seq: u64,
    buckets: HashMap<BucketKey, BucketState>,
    cumulative_spend: CumulativeSpendTracker,
    fleet_sync: Option<AppliedFleetSync>,
}

impl QuotaTrackerState {
    fn new(max_buckets: usize) -> Self {
        let cap = max_buckets.max(1);
        Self {
            max_buckets: cap,
            touch_seq: 0,
            buckets: HashMap::new(),
            cumulative_spend: CumulativeSpendTracker::default(),
            fleet_sync: None,
        }
    }

    fn next_seq(&mut self) -> u64 {
        self.touch_seq = self.touch_seq.wrapping_add(1);
        self.touch_seq
    }

    fn ensure_bucket(&mut self, key: BucketKey) -> &mut BucketState {
        let seq = self.next_seq();
        if !self.buckets.contains_key(&key) && self.buckets.len() >= self.max_buckets {
            self.evict_one();
        }
        let bucket = self
            .buckets
            .entry(key)
            .or_insert_with(|| BucketState::new(seq));
        bucket.last_touched_seq = seq;
        bucket
    }

    fn evict_one(&mut self) {
        // Prefer evicting the least-recently-used idle bucket (`in_flight == 0`)
        // so active concurrency leases are preserved.
        let idle_victim = self
            .buckets
            .iter()
            .filter(|(_, b)| b.in_flight == 0)
            .min_by_key(|(_, b)| b.last_touched_seq)
            .map(|(k, _)| k.clone());

        let victim = idle_victim.or_else(|| {
            self.buckets
                .iter()
                .min_by_key(|(_, b)| b.last_touched_seq)
                .map(|(k, _)| k.clone())
        });

        if let Some(victim_key) = victim {
            self.buckets.remove(&victim_key);
        }
    }

    fn add_cumulative_spend(&mut self, scope: QuotaScope, partition: &str, cost_usd: f64) {
        let seq = self.next_seq();
        let cap = self.max_buckets;
        match scope {
            QuotaScope::Global => {
                self.cumulative_spend.global += cost_usd;
            }
            QuotaScope::Tenant => {
                add_bounded_cumulative(
                    &mut self.cumulative_spend.by_tenant,
                    cap,
                    partition,
                    cost_usd,
                    seq,
                );
            }
            QuotaScope::Agent => {
                add_bounded_cumulative(
                    &mut self.cumulative_spend.by_agent,
                    cap,
                    partition,
                    cost_usd,
                    seq,
                );
            }
            QuotaScope::User => {
                add_bounded_cumulative(
                    &mut self.cumulative_spend.by_user,
                    cap,
                    partition,
                    cost_usd,
                    seq,
                );
            }
        }
    }

    fn current_cumulative_for(&self, scope: QuotaScope, partition: &str) -> f64 {
        match scope {
            QuotaScope::Global => self.cumulative_spend.global,
            QuotaScope::Tenant => self
                .cumulative_spend
                .by_tenant
                .get(partition)
                .map_or(0.0, |(v, _)| *v),
            QuotaScope::Agent => self
                .cumulative_spend
                .by_agent
                .get(partition)
                .map_or(0.0, |(v, _)| *v),
            QuotaScope::User => self
                .cumulative_spend
                .by_user
                .get(partition)
                .map_or(0.0, |(v, _)| *v),
        }
    }

    fn effective_window_spend(
        &self,
        rule: &QuotaRule,
        partition: &str,
        local_hourly: f64,
        local_daily: f64,
        local_monthly: f64,
    ) -> WindowSpend {
        if !rule.can_use_fleet_spend(partition) {
            return WindowSpend {
                hourly_usd: local_hourly,
                daily_usd: local_daily,
                monthly_usd: local_monthly,
            };
        }
        let Some(ref sync) = self.fleet_sync else {
            return WindowSpend {
                hourly_usd: local_hourly,
                daily_usd: local_daily,
                monthly_usd: local_monthly,
            };
        };

        let remote = match rule.scope_by {
            QuotaScope::Global => sync.fleet.global,
            QuotaScope::Tenant => sync
                .fleet
                .by_tenant
                .get(partition)
                .copied()
                .unwrap_or_default(),
            QuotaScope::Agent => sync
                .fleet
                .by_agent
                .get(partition)
                .copied()
                .unwrap_or_default(),
            QuotaScope::User => sync
                .fleet
                .by_user
                .get(partition)
                .copied()
                .unwrap_or_default(),
        };

        let current_cum = self.current_cumulative_for(rule.scope_by, partition);
        let baseline_cum = sync.baseline.get(rule.scope_by, partition);
        let uncaptured_local_delta = (current_cum - baseline_cum).max(0.0);

        WindowSpend {
            hourly_usd: (remote.hourly_usd + uncaptured_local_delta).max(local_hourly),
            daily_usd: (remote.daily_usd + uncaptured_local_delta).max(local_daily),
            monthly_usd: (remote.monthly_usd + uncaptured_local_delta).max(local_monthly),
        }
    }
}

/// Process-lifetime live quota state (token buckets, active concurrency counts,
/// 60-slot rolling USD ring buffers, and fleet spend sync baselines).
#[derive(Debug, Clone)]
pub struct QuotaTracker {
    inner: Arc<Mutex<QuotaTrackerState>>,
}

impl Default for QuotaTracker {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug)]
struct LeasedBucket {
    key: BucketKey,
    tpm: Option<(u64, u64)>,
    reserved_tokens: u64,
}

#[derive(Debug)]
struct ScopePartitions {
    tenant: String,
    agent: Option<String>,
    user: Option<String>,
}

/// `Clone`-free RAII guard representing active quota admission for an in-flight
/// request or stream. Dropping the lease decrements `in_flight` across all
/// matched buckets (reconciling any accrued intermediate usage, or refunding
/// reserved TPM tokens if no usage was recorded or accrued).
#[derive(Debug)]
pub struct QuotaLease {
    state: Option<Arc<Mutex<QuotaTrackerState>>>,
    leased: Vec<LeasedBucket>,
    partitions: Option<ScopePartitions>,
    accrued_tokens: u64,
    accrued_cost_usd: f64,
    recorded: bool,
}

impl QuotaLease {
    /// No-op lease for disabled or non-enforcing policies.
    pub fn noop() -> Self {
        Self {
            state: None,
            leased: Vec::new(),
            partitions: None,
            accrued_tokens: 0,
            accrued_cost_usd: 0.0,
            recorded: true,
        }
    }

    /// Accumulate intermediate billable usage (e.g. paid guard classifier, Jev
    /// router decision, or upstream completion prior to output guardrails) onto
    /// this lease so it is debited even if the request later aborts or blocks.
    pub fn accrue_usage(&mut self, tokens: u64, cost_usd: f64) {
        if self.recorded || self.state.is_none() {
            return;
        }
        self.accrued_tokens = self.accrued_tokens.saturating_add(tokens);
        if cost_usd.is_finite() && cost_usd > 0.0 {
            self.accrued_cost_usd += cost_usd;
        }
    }

    /// Reconcile post-execution token consumption and USD spend against all
    /// leased buckets and scope-level cumulative counters. Idempotent: runs at
    /// most once per lease.
    pub fn record_usage(&mut self, actual_tokens: u64, cost_usd: f64) {
        self.record_usage_at(Instant::now(), Utc::now(), actual_tokens, cost_usd);
    }

    /// Deterministic clock variant of [`Self::record_usage`].
    pub fn record_usage_at(
        &mut self,
        now_instant: Instant,
        now_utc: DateTime<Utc>,
        actual_tokens: u64,
        cost_usd: f64,
    ) {
        if self.recorded {
            return;
        }
        self.recorded = true;

        let Some(ref state_arc) = self.state else {
            return;
        };
        let added_cost = if cost_usd.is_finite() && cost_usd > 0.0 {
            cost_usd
        } else {
            0.0
        };
        let total_tokens = self.accrued_tokens.saturating_add(actual_tokens);
        let valid_cost = self.accrued_cost_usd + added_cost;
        if self.leased.is_empty() && valid_cost == 0.0 {
            return;
        }

        let mut state = state_arc.lock();

        for item in &self.leased {
            let seq = state.next_seq();
            if let Some(bucket) = state.buckets.get_mut(&item.key) {
                bucket.last_touched_seq = seq;
                if let Some((tpm, burst_tokens)) = item.tpm {
                    let tb = bucket
                        .tpm_bucket
                        .get_or_insert_with(|| TokenBucket::new(burst_tokens, now_instant));
                    tb.sync(now_instant, tpm, burst_tokens);
                    let delta = (total_tokens as f64) - (item.reserved_tokens as f64);
                    tb.available = (tb.available - delta).min(burst_tokens as f64);
                }
                if valid_cost > 0.0 {
                    bucket.hourly.record(now_utc, valid_cost);
                    bucket.daily.record(now_utc, valid_cost);
                    bucket.monthly.record(now_utc, valid_cost);
                }
            }
        }

        if valid_cost > 0.0 {
            if let Some(ref parts) = self.partitions {
                state.add_cumulative_spend(QuotaScope::Global, "_global", valid_cost);
                state.add_cumulative_spend(QuotaScope::Tenant, &parts.tenant, valid_cost);
                if let Some(ref agent) = parts.agent {
                    state.add_cumulative_spend(QuotaScope::Agent, agent, valid_cost);
                }
                if let Some(ref user) = parts.user {
                    state.add_cumulative_spend(QuotaScope::User, user, valid_cost);
                }
            }
        }
    }
}

impl Drop for QuotaLease {
    fn drop(&mut self) {
        if self.state.is_none() {
            return;
        }
        if !self.recorded && (self.accrued_tokens > 0 || self.accrued_cost_usd > 0.0) {
            self.record_usage(0, 0.0);
        }
        let Some(ref state_arc) = self.state else {
            return;
        };
        if self.leased.is_empty() {
            return;
        }
        let mut state = state_arc.lock();
        for item in &self.leased {
            if let Some(bucket) = state.buckets.get_mut(&item.key) {
                bucket.in_flight = bucket.in_flight.saturating_sub(1);
                if !self.recorded && item.reserved_tokens > 0 {
                    if let (Some((_, burst_tokens)), Some(ref mut tb)) =
                        (item.tpm, &mut bucket.tpm_bucket)
                    {
                        tb.available =
                            (tb.available + item.reserved_tokens as f64).min(burst_tokens as f64);
                    }
                }
            }
        }
    }
}

fn resolve_tenant<'a>(ctx: &'a RequestCtx, default_tenant: &'a str) -> &'a str {
    ctx.tenant
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            let trimmed = default_tenant.trim();
            if trimmed.is_empty() {
                "unattributed"
            } else {
                trimmed
            }
        })
}

fn resolve_partition<'a>(
    scope: QuotaScope,
    ctx: &'a RequestCtx,
    resolved_tenant: &'a str,
) -> &'a str {
    match scope {
        QuotaScope::Tenant => resolved_tenant,
        QuotaScope::Agent => ctx
            .agent_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("_anonymous"),
        QuotaScope::User => ctx
            .user
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("_anonymous"),
        QuotaScope::Global => "_global",
    }
}

impl QuotaTracker {
    pub fn new() -> Self {
        Self::with_max_buckets(MAX_QUOTA_BUCKETS)
    }

    pub fn with_max_buckets(max_buckets: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(QuotaTrackerState::new(max_buckets))),
        }
    }

    /// Number of live buckets currently held in the tracker.
    pub fn bucket_count(&self) -> usize {
        self.inner.lock().buckets.len()
    }

    /// Capture local cumulative USD spend per `(scope, partition)` prior to querying
    /// [`SpendSource::fetch_window_spend`].
    pub fn snapshot_cumulative_spend(&self) -> CumulativeSpendSnapshot {
        let state = self.inner.lock();
        CumulativeSpendSnapshot {
            global: state.cumulative_spend.global,
            by_tenant: state
                .cumulative_spend
                .by_tenant
                .iter()
                .map(|(k, (v, _))| (k.clone(), *v))
                .collect(),
            by_agent: state
                .cumulative_spend
                .by_agent
                .iter()
                .map(|(k, (v, _))| (k.clone(), *v))
                .collect(),
            by_user: state
                .cumulative_spend
                .by_user
                .iter()
                .map(|(k, (v, _))| (k.clone(), *v))
                .collect(),
        }
    }

    /// Apply a freshly fetched [`FleetSpendSnapshot`] paired with the
    /// [`CumulativeSpendSnapshot`] captured before the query began.
    pub fn apply_fleet_snapshot(
        &self,
        fleet: FleetSpendSnapshot,
        baseline: CumulativeSpendSnapshot,
    ) {
        let mut state = self.inner.lock();
        state.fleet_sync = Some(AppliedFleetSync { fleet, baseline });
    }

    /// Evaluate `policy` for `check` and emit `synapse_quota_decisions_total`
    /// when `policy.is_enforcing()`.
    pub fn acquire_observed(
        &self,
        policy: &QuotaPolicy,
        check: &QuotaCheck<'_>,
        metrics: &GatewayMetrics,
    ) -> Result<QuotaLease, QuotaRejection> {
        if !policy.is_enforcing() {
            return Ok(QuotaLease::noop());
        }
        match self.acquire(policy, check) {
            Ok(lease) => {
                metrics.quota_decision(
                    "_all",
                    check.surface.as_str(),
                    QuotaDimension::Ok.as_str(),
                    "allowed",
                );
                Ok(lease)
            }
            Err(rej) => {
                metrics.quota_decision(
                    &rej.policy,
                    check.surface.as_str(),
                    rej.dimension.as_str(),
                    "rejected",
                );
                Err(rej)
            }
        }
    }

    /// Evaluate all matching rules in `policy` atomically (two-pass all-or-nothing)
    /// using wall-clock `Instant::now()` and `Utc::now()`.
    pub fn acquire(
        &self,
        policy: &QuotaPolicy,
        check: &QuotaCheck<'_>,
    ) -> Result<QuotaLease, QuotaRejection> {
        self.acquire_at(Instant::now(), Utc::now(), policy, check)
    }

    /// Deterministic clock seam for [`Self::acquire`].
    pub fn acquire_at(
        &self,
        now_instant: Instant,
        now_utc: DateTime<Utc>,
        policy: &QuotaPolicy,
        check: &QuotaCheck<'_>,
    ) -> Result<QuotaLease, QuotaRejection> {
        if !policy.is_enforcing() {
            return Ok(QuotaLease::noop());
        }

        let resolved_tenant = resolve_tenant(check.ctx, check.default_tenant);
        let partitions = ScopePartitions {
            tenant: resolved_tenant.to_string(),
            agent: check
                .ctx
                .agent_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            user: check
                .ctx
                .user
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
        };

        let mut matched: Vec<(&QuotaRule, BucketKey)> = Vec::new();
        for rule in &policy.rules {
            if rule.matches(check, resolved_tenant) {
                let partition = resolve_partition(rule.scope_by, check.ctx, resolved_tenant);
                matched.push((
                    rule,
                    BucketKey {
                        rule_name: rule.name.clone(),
                        scope: rule.scope_by,
                        partition: partition.to_string(),
                    },
                ));
            }
        }

        if matched.is_empty() {
            return Ok(QuotaLease {
                state: Some(Arc::clone(&self.inner)),
                leased: Vec::new(),
                partitions: Some(partitions),
                accrued_tokens: 0,
                accrued_cost_usd: 0.0,
                recorded: false,
            });
        }

        let mut state = self.inner.lock();

        // Pass 1 (dry-run): verify every matching rule has headroom without mutating
        // any bucket so a downstream rule rejection never burns upstream buckets.
        for (rule, key) in &matched {
            let existing = state.buckets.get(key);

            // 1. Concurrency check
            if let Some(max_conc) = rule.max_concurrent {
                let in_flight = existing.map_or(0, |b| b.in_flight);
                if in_flight >= max_conc {
                    return Err(QuotaRejection {
                        policy: rule.name.clone(),
                        dimension: QuotaDimension::Concurrent,
                        retry_after_secs: 1,
                        message: format!(
                            "rate limit exceeded on quota policy '{}': max_concurrent ({max_conc}) reached",
                            rule.name
                        ),
                    });
                }
            }

            // 2. Rolling USD spend checks (hourly -> daily -> monthly)
            if rule.hourly_usd.is_some() || rule.daily_usd.is_some() || rule.monthly_usd.is_some() {
                let local_hourly = existing.map_or(0.0, |b| b.hourly.peek_total(now_utc));
                let local_daily = existing.map_or(0.0, |b| b.daily.peek_total(now_utc));
                let local_monthly = existing.map_or(0.0, |b| b.monthly.peek_total(now_utc));
                let effective = state.effective_window_spend(
                    rule,
                    &key.partition,
                    local_hourly,
                    local_daily,
                    local_monthly,
                );

                if let Some(limit) = rule.hourly_usd {
                    if effective.hourly_usd >= limit {
                        let retry_after_secs = existing.map_or(HOURLY_SLOT_SECS as u64, |b| {
                            b.hourly.retry_after_secs(
                                now_utc,
                                limit,
                                effective.hourly_usd,
                                local_hourly,
                            )
                        });
                        return Err(QuotaRejection {
                            policy: rule.name.clone(),
                            dimension: QuotaDimension::HourlyUsd,
                            retry_after_secs,
                            message: format!(
                                "quota exceeded on policy '{}': hourly USD budget (${limit:.4}) exhausted",
                                rule.name
                            ),
                        });
                    }
                }

                if let Some(limit) = rule.daily_usd {
                    if effective.daily_usd >= limit {
                        let retry_after_secs = existing.map_or(DAILY_SLOT_SECS as u64, |b| {
                            b.daily.retry_after_secs(
                                now_utc,
                                limit,
                                effective.daily_usd,
                                local_daily,
                            )
                        });
                        return Err(QuotaRejection {
                            policy: rule.name.clone(),
                            dimension: QuotaDimension::DailyUsd,
                            retry_after_secs,
                            message: format!(
                                "quota exceeded on policy '{}': daily USD budget (${limit:.4}) exhausted",
                                rule.name
                            ),
                        });
                    }
                }

                if let Some(limit) = rule.monthly_usd {
                    if effective.monthly_usd >= limit {
                        let retry_after_secs = existing.map_or(MONTHLY_SLOT_SECS as u64, |b| {
                            b.monthly.retry_after_secs(
                                now_utc,
                                limit,
                                effective.monthly_usd,
                                local_monthly,
                            )
                        });
                        return Err(QuotaRejection {
                            policy: rule.name.clone(),
                            dimension: QuotaDimension::MonthlyUsd,
                            retry_after_secs,
                            message: format!(
                                "quota exceeded on policy '{}': monthly USD budget (${limit:.4}) exhausted",
                                rule.name
                            ),
                        });
                    }
                }
            }

            // 3. RPM token bucket check
            if let Some((rpm, burst)) = rule.rpm {
                let avail = existing
                    .and_then(|b| b.rpm_bucket.as_ref())
                    .map_or(burst as f64, |tb| tb.peek(now_instant, rpm, burst));
                if avail + TOKEN_EPS < 1.0 {
                    let deficit = (1.0 - avail).max(0.0);
                    let rate_per_sec = (rpm as f64) / 60.0;
                    let retry_after_secs = ((deficit / rate_per_sec).ceil() as u64).max(1);
                    return Err(QuotaRejection {
                        policy: rule.name.clone(),
                        dimension: QuotaDimension::Rpm,
                        retry_after_secs,
                        message: format!(
                            "rate limit exceeded on quota policy '{}': requests_per_minute ({rpm}) exceeded",
                            rule.name
                        ),
                    });
                }
            }

            // 4. TPM token bucket check (Model surface only)
            if check.surface == QuotaSurface::Model {
                if let Some((tpm, burst_tokens)) = rule.tpm {
                    let avail = existing
                        .and_then(|b| b.tpm_bucket.as_ref())
                        .map_or(burst_tokens as f64, |tb| {
                            tb.peek(now_instant, tpm, burst_tokens)
                        });
                    let required = if check.estimated_input_tokens > 0 {
                        check.estimated_input_tokens.min(burst_tokens) as f64
                    } else {
                        0.0
                    };
                    if avail <= 0.0 || avail + TOKEN_EPS < required {
                        let target_needed = if required > 0.0 { required } else { 1.0 };
                        let deficit = (target_needed - avail).max(0.0);
                        let rate_per_sec = (tpm as f64) / 60.0;
                        let retry_after_secs = ((deficit / rate_per_sec).ceil() as u64).max(1);
                        return Err(QuotaRejection {
                            policy: rule.name.clone(),
                            dimension: QuotaDimension::Tpm,
                            retry_after_secs,
                            message: format!(
                                "rate limit exceeded on quota policy '{}': tokens_per_minute ({tpm}) exceeded",
                                rule.name
                            ),
                        });
                    }
                }
            }
        }

        // Pass 2 (commit): debit RPM + reserved TPM tokens and increment `in_flight`
        // across every matched bucket.
        let mut leased = Vec::with_capacity(matched.len());
        for (rule, key) in matched {
            let bucket = state.ensure_bucket(key.clone());
            bucket.in_flight = bucket.in_flight.saturating_add(1);

            if let Some((rpm, burst)) = rule.rpm {
                let tb = bucket
                    .rpm_bucket
                    .get_or_insert_with(|| TokenBucket::new(burst, now_instant));
                tb.sync(now_instant, rpm, burst);
                tb.available = (tb.available - 1.0).max(0.0);
            }

            let (leased_tpm, reserved_tokens) = if check.surface == QuotaSurface::Model {
                if let Some((tpm, burst_tokens)) = rule.tpm {
                    let tb = bucket
                        .tpm_bucket
                        .get_or_insert_with(|| TokenBucket::new(burst_tokens, now_instant));
                    tb.sync(now_instant, tpm, burst_tokens);
                    tb.available -= check.estimated_input_tokens as f64;
                    (Some((tpm, burst_tokens)), check.estimated_input_tokens)
                } else {
                    (None, 0)
                }
            } else {
                (None, 0)
            };

            leased.push(LeasedBucket {
                key,
                tpm: leased_tpm,
                reserved_tokens,
            });
        }

        Ok(QuotaLease {
            state: Some(Arc::clone(&self.inner)),
            leased,
            partitions: Some(partitions),
            accrued_tokens: 0,
            accrued_cost_usd: 0.0,
            recorded: false,
        })
    }
}

struct ByteCounter(usize);

impl std::io::Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Count the UTF-8 byte length of `value`'s JSON serialization without heap allocation.
pub(crate) fn json_byte_len<T: Serialize + ?Sized>(value: &T) -> usize {
    let mut counter = ByteCounter(0);
    let _ = serde_json::to_writer(&mut counter, value);
    counter.0
}

/// Spawn a background fleet-spend synchronization loop polling `source` every
/// `interval` and updating `tracker` without double-counting local spend.
/// Returns immediately if `interval.is_zero()`.
pub fn spawn_quota_sync(
    tracker: Arc<QuotaTracker>,
    source: Arc<dyn SpendSource>,
    interval: Duration,
    metrics: Arc<GatewayMetrics>,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if interval.is_zero() || *shutdown_rx.borrow_and_update() {
            return;
        }
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                biased;
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow_and_update() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    let baseline = tracker.snapshot_cumulative_spend();
                    let now = Utc::now();
                    match source.fetch_window_spend(now).await {
                        Ok(fleet) => {
                            tracker.apply_fleet_snapshot(fleet, baseline);
                            metrics.quota_sync("ok");
                        }
                        Err(err) => {
                            tracing::warn!(
                                target: "synapse::quotas",
                                error = %err,
                                "quota fleet spend sync failed; keeping previous snapshot"
                            );
                            metrics.quota_sync("error");
                        }
                    }
                }
            }
        }
    })
}

const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<QuotaPolicy>();
    assert_send_sync::<QuotaTracker>();
    assert_send_sync::<QuotaLease>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use tempfile::TempDir;

    fn ctx(tenant: Option<&str>, agent_id: Option<&str>, user: Option<&str>) -> RequestCtx {
        RequestCtx {
            tenant: tenant.map(str::to_string),
            agent_id: agent_id.map(str::to_string),
            user: user.map(str::to_string),
            ..Default::default()
        }
    }

    fn model_check<'a>(
        ctx: &'a RequestCtx,
        route: Option<&'a str>,
        estimated_input_tokens: u64,
    ) -> QuotaCheck<'a> {
        QuotaCheck {
            surface: QuotaSurface::Model,
            default_tenant: "unattributed",
            ctx,
            target: QuotaTarget {
                route,
                ..Default::default()
            },
            estimated_input_tokens,
        }
    }

    #[test]
    fn schema_accepts_snake_case_toml_and_camelcase_crd_rules() {
        let policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "tenant-standard"
            scope_by = "tenant"
            surfaces = ["model", "mcp", "a2a", "model"]
            tenants = ["*"]
            agents = ["spiffe://prod.acme/ns/fin/sa/*"]
            users = ["*"]
            routes = ["gemini-*", "gpt-4o"]
            mcp_servers = ["*"]
            a2a_agents = ["invoice-*"]
            requests_per_minute = 120
            burst_requests = 150
            max_concurrent = 16
            tokens_per_minute = 200000
            burst_tokens = 250000
            hourly_usd = 10.0
            daily_usd = 100.0
            monthly_usd = 1500.0
            "#,
        )
        .unwrap();
        assert!(policy.is_enforcing());
        assert_eq!(policy.rules_count(), 1);
        assert_eq!(policy.rules()[0].surfaces.len(), 3);

        let crd_rule: QuotaRuleConfig = serde_json::from_value(serde_json::json!({
            "name": "k8s-agent-quota",
            "scopeBy": "agent",
            "mcpServers": ["erp-*"],
            "a2aAgents": ["ghg-*"],
            "requestsPerMinute": 60,
            "burstRequests": 80,
            "maxConcurrent": 4,
            "tokensPerMinute": 50000,
            "burstTokens": 60000,
            "hourlyUsd": 5.0,
            "dailyUsd": 25.0,
            "monthlyUsd": 250.0
        }))
        .unwrap();
        let crd_policy = QuotaPolicy::from_configs(vec![crd_rule]).unwrap();
        assert_eq!(crd_policy.rules_count(), 1);
        assert_eq!(crd_policy.rules()[0].scope_by, QuotaScope::Agent);
    }

    #[test]
    fn schema_rejects_invalid_configs_and_unknown_fields() {
        let bad_cases = [
            // Unknown field (`deny_unknown_fields`)
            r#"
            [[quotas]]
            name = "bad-unknown"
            requests_per_minute = 10
            unknown_key = true
            "#,
            // Zero limits configured
            r#"
            [[quotas]]
            name = "no-limits"
            scope_by = "tenant"
            "#,
            // Empty / invalid rule names
            r#"
            [[quotas]]
            name = ""
            requests_per_minute = 10
            "#,
            r#"
            [[quotas]]
            name = ".."
            requests_per_minute = 10
            "#,
            r#"
            [[quotas]]
            name = "bad space"
            requests_per_minute = 10
            "#,
            // Duplicate rule names
            r#"
            [[quotas]]
            name = "dup"
            requests_per_minute = 10
            [[quotas]]
            name = "dup"
            max_concurrent = 2
            "#,
            // Empty surfaces
            r#"
            [[quotas]]
            name = "empty-surfaces"
            surfaces = []
            requests_per_minute = 10
            "#,
            // Zero or orphaned burst / rpm / tpm / concurrent
            r#"
            [[quotas]]
            name = "zero-rpm"
            requests_per_minute = 0
            "#,
            r#"
            [[quotas]]
            name = "zero-burst-req"
            requests_per_minute = 10
            burst_requests = 0
            "#,
            r#"
            [[quotas]]
            name = "orphan-burst-req"
            burst_requests = 10
            "#,
            r#"
            [[quotas]]
            name = "zero-conc"
            max_concurrent = 0
            "#,
            r#"
            [[quotas]]
            name = "zero-tpm"
            tokens_per_minute = 0
            "#,
            r#"
            [[quotas]]
            name = "zero-burst-tok"
            tokens_per_minute = 100
            burst_tokens = 0
            "#,
            r#"
            [[quotas]]
            name = "orphan-burst-tok"
            burst_tokens = 100
            "#,
            // Invalid USD limits
            r#"
            [[quotas]]
            name = "zero-usd"
            hourly_usd = 0.0
            "#,
            r#"
            [[quotas]]
            name = "neg-usd"
            daily_usd = -1.5
            "#,
            r#"
            [[quotas]]
            name = "nan-usd"
            monthly_usd = nan
            "#,
            r#"
            [[quotas]]
            name = "inf-usd"
            hourly_usd = inf
            "#,
            // Invalid SPIFFE agent pattern
            r#"
            [[quotas]]
            name = "bad-spiffe"
            agents = ["spiffe://BAD_UPPER/ns/x"]
            requests_per_minute = 10
            "#,
            // Invalid mid-string wildcard in routes / tenants
            r#"
            [[quotas]]
            name = "bad-route-glob"
            routes = ["gem*pro"]
            requests_per_minute = 10
            "#,
            r#"
            [[quotas]]
            name = "bad-tenant-glob"
            tenants = ["acme-*"]
            requests_per_minute = 10
            "#,
        ];

        for (idx, raw) in bad_cases.iter().enumerate() {
            assert!(
                QuotaPolicy::from_toml_str(raw).is_err(),
                "case #{idx} unexpectedly succeeded:\n{raw}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn load_modes_handle_absent_file_and_fail_closed_on_broken_symlink() {
        let dir = TempDir::new().unwrap();
        let absent = dir.path().join("quotas.toml");

        let opt = QuotaPolicy::load(QuotasMode::Optional, &absent).unwrap();
        assert!(!opt.is_enforcing());
        assert_eq!(opt.rules_count(), 0);

        let dis = QuotaPolicy::load(QuotasMode::Disabled, &absent).unwrap();
        assert!(!dis.is_enforcing());

        assert!(QuotaPolicy::load(QuotasMode::Required, &absent).is_err());

        // Overlay makes Optional enforcing even when file is absent.
        let overlay_rule: QuotaRuleConfig = serde_json::from_value(serde_json::json!({
            "name": "crd-only",
            "requestsPerMinute": 10
        }))
        .unwrap();
        let with_overlay = QuotaPolicy::from_file_and_overlay(
            QuotasMode::Optional,
            &absent,
            Some(vec![overlay_rule]),
        )
        .unwrap();
        assert!(with_overlay.is_enforcing());
        assert_eq!(with_overlay.rules_count(), 1);

        // Broken symlink MUST fail closed under Optional!
        let broken = dir.path().join("broken_quotas.toml");
        std::os::unix::fs::symlink(dir.path().join("nonexistent_target.toml"), &broken).unwrap();
        assert!(QuotaPolicy::load(QuotasMode::Optional, &broken).is_err());
        assert!(QuotaPolicy::load(QuotasMode::Disabled, &broken).is_ok());
    }

    #[test]
    fn token_bucket_rpm_enforces_burst_and_refills_deterministically() {
        let policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "rpm-rule"
            scope_by = "tenant"
            requests_per_minute = 60
            burst_requests = 2
            "#,
        )
        .unwrap();
        let tracker = QuotaTracker::new();
        let t0 = Instant::now();
        let utc0 = Utc.with_ymd_and_hms(2026, 12, 18, 12, 0, 0).unwrap();
        let acme = ctx(Some("acme"), None, None);
        let beta = ctx(Some("beta"), None, None);

        // 2 immediate calls succeed for tenant `acme`.
        let _l1 = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&acme, Some("fast"), 10))
            .unwrap();
        let _l2 = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&acme, Some("fast"), 10))
            .unwrap();

        // 3rd call at t0 fails with Rpm and retry_after_secs == 1.
        let rej = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&acme, Some("fast"), 10))
            .unwrap_err();
        assert_eq!(rej.policy, "rpm-rule");
        assert_eq!(rej.dimension, QuotaDimension::Rpm);
        assert_eq!(rej.retry_after_secs, 1);
        assert!(!rej.is_budget_exceeded());

        // Tenant `beta` is isolated in its own partition.
        let _beta_lease = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&beta, Some("fast"), 10))
            .unwrap();

        // Advancing Instant by 1s refills 1 request token for `acme`.
        let t1 = t0 + Duration::from_secs(1);
        let _l3 = tracker
            .acquire_at(t1, utc0, &policy, &model_check(&acme, Some("fast"), 10))
            .unwrap();
    }

    #[test]
    fn token_bucket_tpm_handles_reservations_negative_debt_and_abort_refunds() {
        let policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "tpm-rule"
            scope_by = "tenant"
            tokens_per_minute = 6000
            burst_tokens = 1000
            "#,
        )
        .unwrap();
        let tracker = QuotaTracker::new();
        let t0 = Instant::now();
        let utc0 = Utc.with_ymd_and_hms(2026, 12, 18, 12, 0, 0).unwrap();
        let acme = ctx(Some("acme"), None, None);

        // Consume 200 tokens first so available_tokens = 800 (< burst_tokens = 1000).
        {
            let mut warm = tracker
                .acquire_at(t0, utc0, &policy, &model_check(&acme, Some("fast"), 200))
                .unwrap();
            warm.record_usage_at(t0, utc0, 200, 0.0);
        }

        // Prompt with estimated_tokens = 1200 (> available 800, clamped to burst 1000) rejects!
        let rej_big = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&acme, Some("fast"), 1200))
            .unwrap_err();
        assert_eq!(rej_big.dimension, QuotaDimension::Tpm);
        assert_eq!(rej_big.retry_after_secs, 2); // (1000 - 800) / 100 tok/s = 2s

        // Refill 2s back to full 1000 burst.
        let t2 = t0 + Duration::from_secs(2);

        // Cancelled / failed call that drops without `record_usage` refunds reserved tokens!
        {
            let _aborted = tracker
                .acquire_at(t2, utc0, &policy, &model_check(&acme, Some("fast"), 900))
                .unwrap();
        }
        // Still has 1000 available because 900 reservation was refunded on drop:
        let mut lease = tracker
            .acquire_at(t2, utc0, &policy, &model_check(&acme, Some("fast"), 500))
            .unwrap();
        // Actual completion consumed 1500 tokens -> balance goes from 1000 -> -500!
        lease.record_usage_at(t2, utc0, 1500, 0.0);
        // Second call to record_usage is idempotent (no-op).
        lease.record_usage_at(t2, utc0, 9999, 99.0);
        drop(lease);

        // Next call with estimated_tokens = 100 needs 600 tokens at 100 tok/s => retry_after = 6s!
        let rej_debt = tracker
            .acquire_at(t2, utc0, &policy, &model_check(&acme, Some("fast"), 100))
            .unwrap_err();
        assert_eq!(rej_debt.dimension, QuotaDimension::Tpm);
        assert_eq!(rej_debt.retry_after_secs, 6);

        // After 5s, balance is -500 + 500 = 0.0 -> still rejected!
        let t7 = t2 + Duration::from_secs(5);
        assert!(tracker
            .acquire_at(t7, utc0, &policy, &model_check(&acme, Some("fast"), 100))
            .is_err());

        // After 6s, balance is -500 + 600 = +100 -> admitted!
        let t8 = t2 + Duration::from_secs(6);
        let _recovered = tracker
            .acquire_at(t8, utc0, &policy, &model_check(&acme, Some("fast"), 100))
            .unwrap();
    }

    #[test]
    fn multi_rule_dry_run_atomicity_never_debits_upstream_rule_when_downstream_rejects() {
        let policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "global-cap"
            scope_by = "global"
            requests_per_minute = 60
            burst_requests = 2

            [[quotas]]
            name = "tenant-cap"
            scope_by = "tenant"
            requests_per_minute = 60
            burst_requests = 1
            "#,
        )
        .unwrap();
        let tracker = QuotaTracker::new();
        let t0 = Instant::now();
        let utc0 = Utc.with_ymd_and_hms(2026, 12, 18, 12, 0, 0).unwrap();
        let acme = ctx(Some("acme"), None, None);
        let beta = ctx(Some("beta"), None, None);

        // Call 1 from `acme` consumes 1 global token (1 left) and 1 `acme` token (0 left).
        let _l1 = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&acme, Some("fast"), 1))
            .unwrap();

        // Call 2 from `acme` fails on `tenant-cap` — MUST NOT debit `global-cap`'s remaining token!
        let rej = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&acme, Some("fast"), 1))
            .unwrap_err();
        assert_eq!(rej.policy, "tenant-cap");

        // Proof that `global-cap` was NOT debited: `beta` succeeds at t0!
        let _l2 = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&beta, Some("fast"), 1))
            .unwrap();
    }

    #[test]
    fn max_concurrent_blocks_excess_in_flight_and_releases_on_drop() {
        let policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "conc-2"
            scope_by = "agent"
            max_concurrent = 2
            "#,
        )
        .unwrap();
        let tracker = QuotaTracker::new();
        let t0 = Instant::now();
        let utc0 = Utc.with_ymd_and_hms(2026, 12, 18, 12, 0, 0).unwrap();
        let bot = ctx(Some("acme"), Some("spiffe://prod.acme/ns/ai/sa/bot"), None);

        let l1 = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&bot, Some("fast"), 0))
            .unwrap();
        let _l2 = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&bot, Some("fast"), 0))
            .unwrap();

        let rej = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&bot, Some("fast"), 0))
            .unwrap_err();
        assert_eq!(rej.dimension, QuotaDimension::Concurrent);
        assert_eq!(rej.retry_after_secs, 1);

        drop(l1);

        // Immediately unblocked once l1 drops!
        let _l3 = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&bot, Some("fast"), 0))
            .unwrap();
    }

    #[test]
    fn rolling_usd_ring_buffers_expire_across_1h_24h_30d_and_preserve_spend_on_hot_reload() {
        let policy_v1 = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "usd-caps"
            scope_by = "tenant"
            hourly_usd = 5.0
            daily_usd = 10.0
            monthly_usd = 20.0
            "#,
        )
        .unwrap();
        let tracker = QuotaTracker::new();
        let t0 = Instant::now();
        let utc0 = Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 10).unwrap();
        let acme = ctx(Some("acme"), None, None);

        // Spend $5.0 at t=10s -> hits hourly_usd ($5.0).
        {
            let mut l = tracker
                .acquire_at(t0, utc0, &policy_v1, &model_check(&acme, Some("pro"), 10))
                .unwrap();
            l.record_usage_at(t0, utc0, 100, 5.0);
        }

        let rej_hour = tracker
            .acquire_at(t0, utc0, &policy_v1, &model_check(&acme, Some("pro"), 10))
            .unwrap_err();
        assert_eq!(rej_hour.dimension, QuotaDimension::HourlyUsd);
        assert!(rej_hour.is_budget_exceeded());
        assert_eq!(rej_hour.retry_after_secs, 3590);

        // At +3599s (still inside 60th minute slot), hourly cap still blocks; at +3600s it expires!
        let utc_59m59s = utc0 + chrono::Duration::seconds(3589);
        assert!(tracker
            .acquire_at(
                t0,
                utc_59m59s,
                &policy_v1,
                &model_check(&acme, Some("pro"), 10)
            )
            .is_err());

        let utc_1h = Utc.with_ymd_and_hms(2026, 12, 1, 1, 0, 0).unwrap();
        {
            let mut l = tracker
                .acquire_at(t0, utc_1h, &policy_v1, &model_check(&acme, Some("pro"), 10))
                .unwrap();
            // Spend another $5.0 -> daily spend is now $10.0!
            l.record_usage_at(t0, utc_1h, 100, 5.0);
        }

        // Move +1h so hourly is clear ($0), but daily ($10.0) blocks!
        let utc_2h = utc_1h + chrono::Duration::hours(1);
        let rej_day = tracker
            .acquire_at(t0, utc_2h, &policy_v1, &model_check(&acme, Some("pro"), 10))
            .unwrap_err();
        assert_eq!(rej_day.dimension, QuotaDimension::DailyUsd);

        // Hot-reload `policy_v2` raising `daily_usd` from $10 -> $15 while keeping same `tracker`:
        let policy_v2 = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "usd-caps"
            scope_by = "tenant"
            hourly_usd = 10.0
            daily_usd = 15.0
            monthly_usd = 20.0
            "#,
        )
        .unwrap();

        // Tenant is immediately unblocked, AND prior $10 spend is preserved so $5 more hits $15!
        {
            let mut l = tracker
                .acquire_at(t0, utc_2h, &policy_v2, &model_check(&acme, Some("pro"), 10))
                .unwrap();
            l.record_usage_at(t0, utc_2h, 100, 5.0);
        }
        let rej_day_v2 = tracker
            .acquire_at(t0, utc_2h, &policy_v2, &model_check(&acme, Some("pro"), 10))
            .unwrap_err();
        assert_eq!(rej_day_v2.dimension, QuotaDimension::DailyUsd);

        // Advance past 24h -> daily resets ($0), monthly still holds $15.0; spend $5 -> hits $20 monthly!
        let utc_26h = utc0 + chrono::Duration::hours(26);
        {
            let mut l = tracker
                .acquire_at(
                    t0,
                    utc_26h,
                    &policy_v2,
                    &model_check(&acme, Some("pro"), 10),
                )
                .unwrap();
            l.record_usage_at(t0, utc_26h, 100, 5.0);
        }
        let utc_28h = utc0 + chrono::Duration::hours(28);
        let rej_month = tracker
            .acquire_at(
                t0,
                utc_28h,
                &policy_v2,
                &model_check(&acme, Some("pro"), 10),
            )
            .unwrap_err();
        assert_eq!(rej_month.dimension, QuotaDimension::MonthlyUsd);

        // Advance past 31 days -> 30-day rolling window expires completely!
        let utc_31d = utc0 + chrono::Duration::days(31);
        let _ok = tracker
            .acquire_at(
                t0,
                utc_31d,
                &policy_v2,
                &model_check(&acme, Some("pro"), 10),
            )
            .unwrap();
    }

    #[test]
    fn spend_source_sync_reconciles_fleet_spend_without_double_counting() {
        let policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "fleet-daily"
            scope_by = "tenant"
            daily_usd = 12.0
            "#,
        )
        .unwrap();
        let tracker = QuotaTracker::new();
        let t0 = Instant::now();
        let utc0 = Utc.with_ymd_and_hms(2026, 12, 18, 12, 0, 0).unwrap();
        let acme = ctx(Some("acme"), None, None);

        // 1. Spend $4 locally before sync.
        {
            let mut l = tracker
                .acquire_at(t0, utc0, &policy, &model_check(&acme, Some("pro"), 10))
                .unwrap();
            l.record_usage_at(t0, utc0, 50, 4.0);
        }

        // 2. Capture baseline ($4), then apply remote fleet snapshot of $10 (which includes $4 + $6 from peer replica).
        let baseline = tracker.snapshot_cumulative_spend();
        assert_eq!(baseline.get(QuotaScope::Tenant, "acme"), 4.0);

        let mut fleet = FleetSpendSnapshot::default();
        fleet.by_tenant.insert(
            "acme".to_string(),
            WindowSpend {
                hourly_usd: 10.0,
                daily_usd: 10.0,
                monthly_usd: 10.0,
            },
        );
        tracker.apply_fleet_snapshot(fleet, baseline);

        // Effective spend is $10 (NOT $14!), so $12 cap still admits the next call!
        {
            let mut l = tracker
                .acquire_at(t0, utc0, &policy, &model_check(&acme, Some("pro"), 10))
                .unwrap();
            // 3. Spend $2 locally after sync -> effective spend becomes $10 + ($6 - $4) = $12.0!
            l.record_usage_at(t0, utc0, 50, 2.0);
        }

        // Now effective spend == $12.0 >= $12.0 -> rejected!
        let rej = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&acme, Some("pro"), 10))
            .unwrap_err();
        assert_eq!(rej.dimension, QuotaDimension::DailyUsd);
    }

    #[test]
    fn bounded_lru_evicts_idle_buckets_while_preserving_in_flight_leases() {
        let policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "tenant-conc"
            scope_by = "tenant"
            max_concurrent = 1
            "#,
        )
        .unwrap();
        let tracker = QuotaTracker::with_max_buckets(3);
        let t0 = Instant::now();
        let utc0 = Utc.with_ymd_and_hms(2026, 12, 18, 12, 0, 0).unwrap();

        let t_pinned = ctx(Some("pinned"), None, None);
        let t_idle_old = ctx(Some("idle-old"), None, None);
        let t_idle_new = ctx(Some("idle-new"), None, None);
        let t_fourth = ctx(Some("fourth"), None, None);

        // Hold an active lease on `pinned` (`in_flight == 1`, oldest touch_seq).
        let pinned_lease = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&t_pinned, Some("fast"), 0))
            .unwrap();

        // Create and drop two idle buckets (`in_flight == 0`).
        drop(
            tracker
                .acquire_at(
                    t0,
                    utc0,
                    &policy,
                    &model_check(&t_idle_old, Some("fast"), 0),
                )
                .unwrap(),
        );
        drop(
            tracker
                .acquire_at(
                    t0,
                    utc0,
                    &policy,
                    &model_check(&t_idle_new, Some("fast"), 0),
                )
                .unwrap(),
        );
        assert_eq!(tracker.bucket_count(), 3);

        // Inserting a 4th bucket must evict `idle-old` (LRU with in_flight == 0) and preserve `pinned`!
        drop(
            tracker
                .acquire_at(t0, utc0, &policy, &model_check(&t_fourth, Some("fast"), 0))
                .unwrap(),
        );
        assert_eq!(tracker.bucket_count(), 3);

        // `pinned` still has `in_flight == 1`, so a 2nd concurrent call on `pinned` is rejected!
        assert_eq!(
            tracker
                .acquire_at(t0, utc0, &policy, &model_check(&t_pinned, Some("fast"), 0))
                .unwrap_err()
                .dimension,
            QuotaDimension::Concurrent
        );

        drop(pinned_lease);
        let _ok = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&t_pinned, Some("fast"), 0))
            .unwrap();
    }

    #[tokio::test]
    async fn spawn_quota_sync_updates_tracker_and_stops_on_shutdown() {
        struct MockSpendSource;
        #[async_trait]
        impl SpendSource for MockSpendSource {
            async fn fetch_window_spend(
                &self,
                _now: DateTime<Utc>,
            ) -> Result<FleetSpendSnapshot, LedgerError> {
                let mut snap = FleetSpendSnapshot::default();
                snap.by_tenant.insert(
                    "acme".into(),
                    WindowSpend {
                        hourly_usd: 25.0,
                        daily_usd: 25.0,
                        monthly_usd: 25.0,
                    },
                );
                Ok(snap)
            }
        }

        let policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "sync-cap"
            scope_by = "tenant"
            hourly_usd = 20.0
            "#,
        )
        .unwrap();
        let tracker = Arc::new(QuotaTracker::new());
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let handle = spawn_quota_sync(
            Arc::clone(&tracker),
            Arc::new(MockSpendSource),
            Duration::from_millis(20),
            GatewayMetrics::noop(),
            shutdown_rx,
        );

        let acme = ctx(Some("acme"), None, None);
        for _ in 0..50 {
            if tracker
                .acquire(&policy, &model_check(&acme, Some("fast"), 1))
                .is_err()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let rej = tracker
            .acquire(&policy, &model_check(&acme, Some("fast"), 1))
            .unwrap_err();
        assert_eq!(rej.dimension, QuotaDimension::HourlyUsd);

        let _ = shutdown_tx.send(true);
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("sync loop exits promptly on shutdown")
            .unwrap();
    }

    #[test]
    fn hot_reload_clamps_lowered_burst_and_preserves_state_when_burst_rises() {
        let p_high = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "dynamic-burst"
            scope_by = "tenant"
            requests_per_minute = 60
            burst_requests = 5
            "#,
        )
        .unwrap();
        let p_low = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "dynamic-burst"
            scope_by = "tenant"
            requests_per_minute = 60
            burst_requests = 2
            "#,
        )
        .unwrap();

        let tracker = QuotaTracker::new();
        let t0 = Instant::now();
        let utc0 = Utc.with_ymd_and_hms(2026, 12, 18, 12, 0, 0).unwrap();
        let acme = ctx(Some("acme"), None, None);

        // Consume 1 token under burst=5 -> 4 tokens left.
        let _l1 = tracker
            .acquire_at(t0, utc0, &p_high, &model_check(&acme, Some("fast"), 0))
            .unwrap();

        // Hot-reload lowers burst to 2 -> available clamps from 4 -> 2, so only 2 calls pass at t0!
        let _l2 = tracker
            .acquire_at(t0, utc0, &p_low, &model_check(&acme, Some("fast"), 0))
            .unwrap();
        let _l3 = tracker
            .acquire_at(t0, utc0, &p_low, &model_check(&acme, Some("fast"), 0))
            .unwrap();
        assert!(tracker
            .acquire_at(t0, utc0, &p_low, &model_check(&acme, Some("fast"), 0))
            .is_err());

        // Hot-reload back to burst=5 -> consumed state (0 available) is preserved at t0!
        assert!(tracker
            .acquire_at(t0, utc0, &p_high, &model_check(&acme, Some("fast"), 0))
            .is_err());
    }

    #[test]
    fn spiffe_matching_anonymous_partitioning_and_surface_targets_work_strictly() {
        let policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "anon-agent-cap"
            scope_by = "agent"
            surfaces = ["mcp"]
            mcp_servers = ["erp-*"]
            requests_per_minute = 60
            burst_requests = 1

            [[quotas]]
            name = "fin-spiffe-cap"
            scope_by = "agent"
            agents = ["spiffe://prod.acme/ns/fin/sa/*"]
            surfaces = ["a2a"]
            a2a_agents = ["invoice-agent"]
            requests_per_minute = 60
            burst_requests = 1
            "#,
        )
        .unwrap();
        let tracker = QuotaTracker::new();
        let t0 = Instant::now();
        let utc0 = Utc.with_ymd_and_hms(2026, 12, 18, 12, 0, 0).unwrap();

        // Unauthenticated MCP call to `erp-prod` buckets under `_anonymous` and hits limit on call 2.
        let anon = ctx(Some("acme"), None, None);
        let mcp_erp = QuotaCheck {
            surface: QuotaSurface::Mcp,
            default_tenant: "unattributed",
            ctx: &anon,
            target: QuotaTarget {
                mcp_server: Some("erp-prod"),
                ..Default::default()
            },
            estimated_input_tokens: 0,
        };
        let _m1 = tracker.acquire_at(t0, utc0, &policy, &mcp_erp).unwrap();
        assert_eq!(
            tracker
                .acquire_at(t0, utc0, &policy, &mcp_erp)
                .unwrap_err()
                .policy,
            "anon-agent-cap"
        );

        // Trust-domain spoof `spiffe://prod.acme.evil/...` does NOT match `fin-spiffe-cap`.
        let evil = ctx(
            Some("acme"),
            Some("spiffe://prod.acme.evil/ns/fin/sa/bot"),
            None,
        );
        let a2a_evil = QuotaCheck {
            surface: QuotaSurface::A2a,
            default_tenant: "unattributed",
            ctx: &evil,
            target: QuotaTarget {
                a2a_agent: Some("invoice-agent"),
                ..Default::default()
            },
            estimated_input_tokens: 0,
        };
        let _e1 = tracker.acquire_at(t0, utc0, &policy, &a2a_evil).unwrap();
        let _e2 = tracker.acquire_at(t0, utc0, &policy, &a2a_evil).unwrap();

        // Valid SPIFFE agent matches `fin-spiffe-cap` and converts cleanly into GatewayError::RateLimited.
        let good = ctx(Some("acme"), Some("spiffe://prod.acme/ns/fin/sa/bot"), None);
        let a2a_good = QuotaCheck {
            surface: QuotaSurface::A2a,
            default_tenant: "unattributed",
            ctx: &good,
            target: QuotaTarget {
                a2a_agent: Some("invoice-agent"),
                ..Default::default()
            },
            estimated_input_tokens: 0,
        };
        let _g1 = tracker.acquire_at(t0, utc0, &policy, &a2a_good).unwrap();
        let rej = tracker
            .acquire_at(t0, utc0, &policy, &a2a_good)
            .unwrap_err();
        let gw_err: GatewayError = rej.into();
        assert!(matches!(
            gw_err,
            GatewayError::RateLimited {
                ref policy,
                dimension: "rpm",
                is_budget: false,
                ..
            } if policy == "fin-spiffe-cap"
        ));
    }

    #[test]
    fn narrowed_principal_and_non_model_rules_remain_isolated_from_fleet_spend() {
        let policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "tenant-agent-subcap"
            scope_by = "tenant"
            agents = ["spiffe://prod.acme/ns/fin/sa/*"]
            daily_usd = 5.0

            [[quotas]]
            name = "global-acme-only"
            scope_by = "global"
            tenants = ["acme"]
            daily_usd = 5.0

            [[quotas]]
            name = "agent-acme-only"
            scope_by = "agent"
            tenants = ["acme"]
            agents = ["spiffe://prod.acme/ns/fin/sa/*"]
            daily_usd = 5.0

            [[quotas]]
            name = "mcp-only-usd"
            scope_by = "tenant"
            surfaces = ["mcp"]
            daily_usd = 5.0
            "#,
        )
        .unwrap();

        let anon_policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "anon-agent-usd"
            scope_by = "agent"
            daily_usd = 5.0
            "#,
        )
        .unwrap();

        let tracker = QuotaTracker::new();
        let t0 = Instant::now();
        let utc0 = Utc.with_ymd_and_hms(2026, 12, 18, 12, 0, 0).unwrap();
        let fin_uri = "spiffe://prod.acme/ns/fin/sa/bot";

        // Record $50 local spend on tenant `beta` with `hr` agent so `cumulative_spend.global`
        // reaches $50 without touching `acme`'s local ring buffers.
        let beta_hr = ctx(Some("beta"), Some("spiffe://prod.acme/ns/hr/sa/bot"), None);
        {
            let mut l = tracker
                .acquire_at(t0, utc0, &policy, &model_check(&beta_hr, Some("fast"), 1))
                .unwrap();
            l.record_usage_at(t0, utc0, 10, 50.0);
        }

        // Apply $100 fleet spend across global, tenant `acme`, `fin` agent, and `_anonymous`.
        let baseline = CumulativeSpendSnapshot::default();
        let mut fleet = FleetSpendSnapshot {
            global: WindowSpend {
                hourly_usd: 100.0,
                daily_usd: 100.0,
                monthly_usd: 100.0,
            },
            ..Default::default()
        };
        fleet.by_tenant.insert(
            "acme".to_string(),
            WindowSpend {
                hourly_usd: 100.0,
                daily_usd: 100.0,
                monthly_usd: 100.0,
            },
        );
        fleet.by_agent.insert(
            fin_uri.to_string(),
            WindowSpend {
                hourly_usd: 100.0,
                daily_usd: 100.0,
                monthly_usd: 100.0,
            },
        );
        fleet.by_agent.insert(
            "_anonymous".to_string(),
            WindowSpend {
                hourly_usd: 100.0,
                daily_usd: 100.0,
                monthly_usd: 100.0,
            },
        );
        tracker.apply_fleet_snapshot(fleet, baseline);

        // 1. `fin` agent on tenant `acme` matches `tenant-agent-subcap`, `global-acme-only`,
        // and `agent-acme-only` — none of which may bleed the $100 unfiltered fleet spend!
        let fin_agent = ctx(Some("acme"), Some(fin_uri), None);
        let _ok_fin = tracker
            .acquire_at(t0, utc0, &policy, &model_check(&fin_agent, Some("fast"), 1))
            .unwrap();

        // 2. Unauthenticated caller buckets under `_anonymous` on `anon-agent-usd` and is isolated.
        let anon = ctx(Some("gamma"), None, None);
        let _ok_anon = tracker
            .acquire_at(t0, utc0, &anon_policy, &model_check(&anon, Some("fast"), 1))
            .unwrap();

        // 3. `mcp-only-usd` (`surfaces = ["mcp"]`) does not bleed Model fleet spend for `acme`.
        let acme_only = ctx(Some("acme"), None, None);
        let mcp_acme = QuotaCheck {
            surface: QuotaSurface::Mcp,
            default_tenant: "unattributed",
            ctx: &acme_only,
            target: QuotaTarget {
                mcp_server: Some("erp"),
                ..Default::default()
            },
            estimated_input_tokens: 0,
        };
        let _ok_mcp = tracker.acquire_at(t0, utc0, &policy, &mcp_acme).unwrap();
    }

    #[test]
    fn per_scope_cumulative_lru_isolates_tenant_and_agent_baselines_from_user_churn() {
        let policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "tenant-daily"
            scope_by = "tenant"
            daily_usd = 12.0

            [[quotas]]
            name = "agent-daily"
            scope_by = "agent"
            daily_usd = 12.0
            "#,
        )
        .unwrap();

        let tracker = QuotaTracker::with_max_buckets(4);
        let t0 = Instant::now();
        let utc0 = Utc.with_ymd_and_hms(2026, 12, 18, 12, 0, 0).unwrap();
        let agent_uri = "spiffe://prod.acme/ns/ai/sa/steady";

        // Record $4 on tenant `acme` + `steady` agent.
        let base_caller = ctx(Some("acme"), Some(agent_uri), Some("initial-user"));
        {
            let mut l = tracker
                .acquire_at(
                    t0,
                    utc0,
                    &policy,
                    &model_check(&base_caller, Some("fast"), 1),
                )
                .unwrap();
            l.record_usage_at(t0, utc0, 10, 4.0);
        }

        // Flood 20 distinct `user` values on a second tenant so `by_user` evicts 16+ times.
        for idx in 0..20 {
            let user_id = format!("ephemeral-user-{idx}");
            let churn_caller = ctx(
                Some("churn-tenant"),
                Some("spiffe://prod.acme/ns/ai/sa/churn"),
                Some(&user_id),
            );
            let mut l = tracker
                .acquire_at(
                    t0,
                    utc0,
                    &policy,
                    &model_check(&churn_caller, Some("fast"), 1),
                )
                .unwrap();
            l.record_usage_at(t0, utc0, 1, 0.01);
        }

        // Snapshot cumulative baselines: `acme` and `steady` MUST still be intact ($4.0)!
        let baseline = tracker.snapshot_cumulative_spend();
        assert_eq!(baseline.get(QuotaScope::Tenant, "acme"), 4.0);
        assert_eq!(baseline.get(QuotaScope::Agent, agent_uri), 4.0);
        assert_eq!(baseline.get(QuotaScope::Agent, "_anonymous"), 0.0);

        // Apply fleet snapshot of $10 (which includes the $4) -> effective spend is $10, NOT $14!
        let mut fleet = FleetSpendSnapshot::default();
        fleet.by_tenant.insert(
            "acme".to_string(),
            WindowSpend {
                hourly_usd: 10.0,
                daily_usd: 10.0,
                monthly_usd: 10.0,
            },
        );
        fleet.by_agent.insert(
            agent_uri.to_string(),
            WindowSpend {
                hourly_usd: 10.0,
                daily_usd: 10.0,
                monthly_usd: 10.0,
            },
        );
        tracker.apply_fleet_snapshot(fleet, baseline);

        // Call under $12 daily cap succeeds because neither tenant nor agent baseline was evicted!
        let _ok = tracker
            .acquire_at(
                t0,
                utc0,
                &policy,
                &model_check(&base_caller, Some("fast"), 1),
            )
            .unwrap();
    }

    #[test]
    fn rolling_window_retry_after_handles_backward_utc_clock_jump() {
        let policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "hourly-cap"
            scope_by = "tenant"
            hourly_usd = 5.0
            "#,
        )
        .unwrap();
        let tracker = QuotaTracker::new();
        let t0 = Instant::now();
        // Record $5 at 00:01:10 (slot 1, expires at slot 61 = 01:01:00 = 3660s).
        let utc_later = Utc.with_ymd_and_hms(2026, 12, 1, 0, 1, 10).unwrap();
        let acme = ctx(Some("acme"), None, None);
        {
            let mut l = tracker
                .acquire_at(t0, utc_later, &policy, &model_check(&acme, Some("pro"), 1))
                .unwrap();
            l.record_usage_at(t0, utc_later, 10, 5.0);
        }

        // Simulate a 30s backward NTP clock jump to 00:00:40 (epoch 40s, slot 0 < current_slot_id 1).
        // Slot 1 still expires at 01:01:00 (epoch 3660s), so Retry-After should be 3660 - 40 = 3620s!
        let utc_earlier = Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 40).unwrap();
        let rej = tracker
            .acquire_at(
                t0,
                utc_earlier,
                &policy,
                &model_check(&acme, Some("pro"), 1),
            )
            .unwrap_err();
        assert_eq!(rej.dimension, QuotaDimension::HourlyUsd);
        assert_eq!(rej.retry_after_secs, 3620);
    }

    #[test]
    fn accrue_usage_reconciles_on_drop_and_combines_with_record_usage() {
        let policy = QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "accrual-cap"
            scope_by = "tenant"
            max_concurrent = 1
            tokens_per_minute = 60
            burst_tokens = 1000
            daily_usd = 1.50
            "#,
        )
        .unwrap();
        let tracker = QuotaTracker::new();
        let t0 = Instant::now();
        let u0 = Utc.with_ymd_and_hms(2026, 12, 1, 12, 0, 0).unwrap();
        let acme = ctx(Some("acme"), None, None);

        // 1. Reserve 600 TPM tokens, accrue 200 classifier tokens + $1.00, then drop WITHOUT
        // calling `record_usage` (simulating `ContentBlocked` / `AllLegsFailed`):
        // - `in_flight` drops back to 0
        // - 400 unused reserved TPM tokens are refunded (leaving 800 TPM available)
        // - $1.00 accrued spend is charged to `daily_usd` and `cumulative_spend`!
        {
            let mut lease = tracker
                .acquire_at(t0, u0, &policy, &model_check(&acme, Some("fast"), 600))
                .unwrap();
            lease.accrue_usage(200, 1.00);
        }
        assert!(
            (tracker
                .snapshot_cumulative_spend()
                .get(QuotaScope::Tenant, "acme")
                - 1.00)
                .abs()
                < 1e-9
        );

        // 700 estimated tokens <= 800 remaining TPM succeeds (would have failed if 600 wasn't refunded to 200!).
        // Accrue $0.30 router spend + record $0.30 completion spend -> $1.60 >= $1.50 `daily_usd`!
        {
            let mut lease2 = tracker
                .acquire_at(t0, u0, &policy, &model_check(&acme, Some("fast"), 700))
                .unwrap();
            lease2.accrue_usage(100, 0.30);
            lease2.record_usage_at(t0, u0, 200, 0.30);
        }

        let rej = tracker
            .acquire_at(t0, u0, &policy, &model_check(&acme, Some("fast"), 1))
            .unwrap_err();
        assert_eq!(rej.dimension, QuotaDimension::DailyUsd);
    }

    #[test]
    fn control_characters_rejected_across_all_rule_string_fields_without_echoing_raw_bytes() {
        let base_rule = || QuotaRuleConfig {
            name: "clean-rule".to_string(),
            scope_by: QuotaScope::Tenant,
            surfaces: default_surfaces(),
            tenants: None,
            agents: None,
            users: None,
            routes: None,
            mcp_servers: None,
            a2a_agents: None,
            requests_per_minute: Some(60),
            burst_requests: None,
            max_concurrent: None,
            tokens_per_minute: None,
            burst_tokens: None,
            hourly_usd: None,
            daily_usd: None,
            monthly_usd: None,
        };

        let mut cases: Vec<(&str, QuotaRuleConfig)> = Vec::new();
        for bad in ["bad-rule\n", "\tbad-rule", "bad\x1b[31mrule", "bad\0rule"] {
            let mut r = base_rule();
            r.name = bad.to_string();
            cases.push(("name", r));
        }
        for bad in ["acme\n", "\racme", "ac\x1bme", "\tacme"] {
            let mut r = base_rule();
            r.tenants = Some(vec![bad.to_string()]);
            cases.push(("tenants", r));
        }
        for bad in ["alice\n", "\ralice", "al\x1bice", "\talice"] {
            let mut r = base_rule();
            r.users = Some(vec![bad.to_string()]);
            cases.push(("users", r));
        }
        for bad in [
            "spiffe://prod.acme/ns/fin/sa/bot\n",
            "\tspiffe://prod.acme/*",
            "spiffe://prod.acme/ns/\x1b[2J/sa/bot",
            "not-spiffe\x1b[31m",
        ] {
            let mut r = base_rule();
            r.agents = Some(vec![bad.to_string()]);
            cases.push(("agents", r));
        }
        for bad in ["fast\n", "\rfast*", "fa\x1bst*", "\tfast"] {
            let mut r = base_rule();
            r.routes = Some(vec![bad.to_string()]);
            cases.push(("routes", r));
        }
        for bad in ["erp\n", "\rerp*", "er\x1bp*", "\terp"] {
            let mut r = base_rule();
            r.mcp_servers = Some(vec![bad.to_string()]);
            cases.push(("mcp_servers", r));
        }
        for bad in ["auditor\n", "\rauditor*", "aud\x1bitor*", "\tauditor"] {
            let mut r = base_rule();
            r.a2a_agents = Some(vec![bad.to_string()]);
            cases.push(("a2a_agents", r));
        }

        for (field, cfg) in cases {
            let err = QuotaPolicy::from_configs(vec![cfg])
                .expect_err(&format!("expected control-char rejection on '{field}'"));
            let rendered = format!("{err:#}");
            assert!(
                !rendered.chars().any(char::is_control),
                "error for '{field}' leaked raw control characters: {rendered:?}"
            );
        }
    }
}
