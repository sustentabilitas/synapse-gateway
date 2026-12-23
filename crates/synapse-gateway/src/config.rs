//! Layered runtime config (env + file paths). Env takes precedence.

use std::collections::HashMap;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct Config {
    pub addr: String,
    pub metrics_addr: String,
    pub routes_path: String,
    pub pricing_path: String,
    pub guardrails_path: String,
    pub a2a_path: String,
    pub mcp_path: String,
    pub access_policy_path: String,
    pub access_policy_mode: AccessPolicyMode,
    pub extensions_path: String,
    pub extensions_mode: crate::extensions::ExtensionsMode,
    pub quotas_path: String,
    pub quotas_mode: crate::quotas::QuotasMode,
    pub quota_sync_interval: Duration,
    /// A2A durable task store startup mode (`SYNAPSE_TASKS_MODE`, default `disabled`).
    pub tasks_mode: crate::tasks::TasksMode,
    /// Task store backend (`SYNAPSE_TASKS_BACKEND`); required unless `tasks_mode` is `disabled`.
    pub tasks_backend: Option<TaskBackend>,
    /// Task store DSN (`SYNAPSE_TASKS_DSN`) — its own pool, never the ledger's.
    pub tasks_dsn: Option<String>,
    /// §5.6 duration/limit knobs consumed by `TaskBroker::new` (Task 5).
    pub tasks_limits: crate::tasks::TaskLimits,
    /// `SYNAPSE_TASKS_PUSH_ALLOWLIST` (Task 9) — hosts exempt from the push
    /// delivery SSRF address check (`tasks/push.rs`'s `PushDispatcher`),
    /// comma-separated, lowercased. Parsed and validated here rather than
    /// inside `tasks/push.rs` at delivery time: every other `SYNAPSE_TASKS_*`
    /// setting is parsed and validated at boot in this module, and this is
    /// the one setting whose entire purpose is relaxing a security control —
    /// a malformed or typo'd entry failing silently at delivery time (quietly
    /// never matching anything) is exactly the failure mode that must not
    /// happen here. Unset or empty is the empty (deny-all-exceptions)
    /// allowlist, which is the common case and is not an error.
    pub tasks_push_allowlist: Vec<String>,
    pub ai_task_types_path: String,
    pub harnesses_path: String,
    pub config_watch: bool,
    pub config_watch_interval: Duration,
    pub k8s_watch: bool,
    pub k8s_api_url: Option<String>,
    pub k8s_namespace: Option<String>,
    pub k8s_token_path: String,
    pub k8s_ca_path: String,
    pub shutdown_timeout: Duration,
    pub ledger_backends: Vec<LedgerBackend>,
    pub default_tenant: String,
    pub request_timeout: Duration,
    pub stream_idle_timeout: Duration,
    pub embed_default_input_per_mtok: f64,
    /// Provider credentials/base-urls, read straight from the env map.
    pub env: HashMap<String, String>,
    /// How to treat a route whose provider this process cannot satisfy.
    pub provider_validation: ProviderValidation,
    /// Whether the guardrails file and every named policy must exist.
    pub guardrails_mode: GuardrailsMode,
    /// Which models the Gemini passthrough forwards.
    pub passthrough_models: PassthroughModels,
    /// Where the A2A admin routes are served.
    pub admin_addr: AdminAddr,
    /// SPIFFE mTLS, built-in STS, OIDC JWKS, and DPoP authentication settings.
    pub identity: IdentitySettings,
    /// Structured log format (`SYNAPSE_LOG_FORMAT=text|json`, default `text`).
    pub log_format: LogFormat,
    /// Opt-in metadata-only HTTP access logging (`SYNAPSE_ACCESS_LOG`, default `false`).
    pub access_log: bool,
    /// OpenTelemetry trace sampling strategy (`OTEL_TRACES_SAMPLER` + `OTEL_TRACES_SAMPLER_ARG`).
    pub otel_traces_sampler: OtelTracesSampler,
    /// Resolved OTLP/HTTP `/v1/traces` collector URL, if configured.
    pub otlp_traces_endpoint: Option<String>,
}

/// Output format for process `tracing` events (`SYNAPSE_LOG_FORMAT`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

impl LogFormat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Json => "json",
        }
    }

    pub fn from_env(env: &HashMap<String, String>) -> anyhow::Result<Self> {
        let Some(raw) = env
            .get("SYNAPSE_LOG_FORMAT")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        else {
            return Ok(Self::Text);
        };
        match raw.to_ascii_lowercase().as_str() {
            "text" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            _ => anyhow::bail!("unknown SYNAPSE_LOG_FORMAT '{raw}' (text|json)"),
        }
    }
}

/// OpenTelemetry trace sampling strategy (`OTEL_TRACES_SAMPLER` + `OTEL_TRACES_SAMPLER_ARG`).
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum OtelTracesSampler {
    #[default]
    AlwaysOn,
    AlwaysOff,
    TraceIdRatio(f64),
    ParentBasedAlwaysOn,
    ParentBasedAlwaysOff,
    ParentBasedTraceIdRatio(f64),
}

impl OtelTracesSampler {
    pub fn from_env(env: &HashMap<String, String>) -> anyhow::Result<Self> {
        let ratio = match env
            .get("OTEL_TRACES_SAMPLER_ARG")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            Some(arg_raw) => {
                let parsed: f64 = arg_raw.parse().map_err(|_| {
                    anyhow::anyhow!(
                        "invalid OTEL_TRACES_SAMPLER_ARG '{arg_raw}': must be a finite number in 0.0..=1.0"
                    )
                })?;
                if !parsed.is_finite() || !(0.0..=1.0).contains(&parsed) {
                    anyhow::bail!(
                        "invalid OTEL_TRACES_SAMPLER_ARG '{arg_raw}': must be in 0.0..=1.0"
                    );
                }
                parsed
            }
            None => 1.0,
        };

        let Some(raw) = env
            .get("OTEL_TRACES_SAMPLER")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        else {
            return Ok(Self::AlwaysOn);
        };

        match raw.to_ascii_lowercase().as_str() {
            "always_on" => Ok(Self::AlwaysOn),
            "always_off" => Ok(Self::AlwaysOff),
            "traceidratio" => Ok(Self::TraceIdRatio(ratio)),
            "parentbased_always_on" => Ok(Self::ParentBasedAlwaysOn),
            "parentbased_always_off" => Ok(Self::ParentBasedAlwaysOff),
            "parentbased_traceidratio" => Ok(Self::ParentBasedTraceIdRatio(ratio)),
            _ => anyhow::bail!(
                "unknown OTEL_TRACES_SAMPLER '{raw}' (always_on|always_off|traceidratio|parentbased_always_on|parentbased_always_off|parentbased_traceidratio)"
            ),
        }
    }
}

fn resolve_otlp_traces_endpoint(env: &HashMap<String, String>) -> anyhow::Result<Option<String>> {
    if let Some(explicit) = env
        .get("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        return validate_base_http_url(explicit, "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").map(Some);
    }
    if let Some(base) = env
        .get("OTEL_EXPORTER_OTLP_ENDPOINT")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        let normalized = validate_base_http_url(base, "OTEL_EXPORTER_OTLP_ENDPOINT")?;
        return Ok(Some(format!("{normalized}/v1/traces")));
    }
    Ok(None)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LedgerBackend {
    Sqlite,
    Postgres,
    Pubsub,
    Sns,
}

impl LedgerBackend {
    pub fn label(self) -> &'static str {
        match self {
            LedgerBackend::Sqlite => "sqlite",
            LedgerBackend::Postgres => "postgres",
            LedgerBackend::Pubsub => "pubsub",
            LedgerBackend::Sns => "sns",
        }
    }
}

fn parse_ledger_backends(list: &str) -> anyhow::Result<Vec<LedgerBackend>> {
    let mut out: Vec<LedgerBackend> = Vec::new();
    for raw in list.split(',') {
        let name = raw.trim().to_ascii_lowercase();
        if name.is_empty() {
            continue;
        }
        let b = match name.as_str() {
            "sqlite" => LedgerBackend::Sqlite,
            "postgres" => LedgerBackend::Postgres,
            "pubsub" => LedgerBackend::Pubsub,
            "sns" => LedgerBackend::Sns,
            other => anyhow::bail!("unknown ledger backend '{other}' (sqlite|postgres|pubsub|sns)"),
        };
        if out.contains(&b) {
            anyhow::bail!("duplicate ledger backend '{name}' in SYNAPSE_LEDGER_BACKENDS");
        }
        out.push(b);
    }
    if out.is_empty() {
        anyhow::bail!("SYNAPSE_LEDGER_BACKENDS resolved to an empty backend list");
    }
    Ok(out)
}

/// A2A durable task store backend, selected by `SYNAPSE_TASKS_BACKEND`.
///
/// Unlike [`LedgerBackend`], exactly one is active at a time (spec §5.15: the
/// task store is config-selected, never fanned out — two stores receiving the
/// same writes would diverge with no answer to which one `tasks/get` believes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskBackend {
    Sqlite,
    Postgres,
}

impl TaskBackend {
    pub fn label(self) -> &'static str {
        match self {
            TaskBackend::Sqlite => "sqlite",
            TaskBackend::Postgres => "postgres",
        }
    }
}

/// The task backend names this binary was actually compiled with, so an
/// unknown `SYNAPSE_TASKS_BACKEND` value fails naming only what could ever
/// have worked — the message differs by feature flags rather than listing a
/// static, binary-independent set.
fn compiled_task_backends() -> Vec<&'static str> {
    [
        cfg!(feature = "tasks-sqlite").then_some("sqlite"),
        cfg!(feature = "tasks-postgres").then_some("postgres"),
    ]
    .into_iter()
    .flatten()
    .collect()
}

fn parse_task_backend(raw: &str) -> anyhow::Result<TaskBackend> {
    let name = raw.trim().to_ascii_lowercase();
    match name.as_str() {
        "sqlite" if cfg!(feature = "tasks-sqlite") => Ok(TaskBackend::Sqlite),
        "postgres" if cfg!(feature = "tasks-postgres") => Ok(TaskBackend::Postgres),
        _ => {
            let compiled = Some(compiled_task_backends().join("|"))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "none".to_string());
            anyhow::bail!("unknown SYNAPSE_TASKS_BACKEND '{name}' (compiled-in: {compiled})")
        }
    }
}

/// Parses `SYNAPSE_TASKS_PUSH_ALLOWLIST` into lowercased host entries,
/// failing loudly (rather than silently dropping) on a blank entry — the
/// classic symptom of a stray comma (`"a,,b"` or a trailing `"a,"`) — since
/// this setting exists to relax a security control and a config typo here
/// must not resolve to "quietly matches nothing."
fn parse_tasks_push_allowlist(env: &HashMap<String, String>) -> anyhow::Result<Vec<String>> {
    let Some(raw) = env
        .get("SYNAPSE_TASKS_PUSH_ALLOWLIST")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    else {
        return Ok(Vec::new());
    };

    raw.split(',')
        .map(|entry| {
            let host = entry.trim();
            anyhow::ensure!(
                !host.is_empty(),
                "SYNAPSE_TASKS_PUSH_ALLOWLIST must not contain an empty entry \
                 (check for a stray or trailing comma): '{raw}'"
            );
            anyhow::ensure!(
                !host.chars().any(char::is_whitespace),
                "SYNAPSE_TASKS_PUSH_ALLOWLIST entry '{host}' must not contain whitespace"
            );
            Ok(host.to_ascii_lowercase())
        })
        .collect()
}

/// What to do when a route table references a provider this process cannot build —
/// a credential absent from the env, or an id this binary does not recognise.
///
/// `Strict` (the default) refuses to start. That is the right default for a
/// dedicated gateway: a route table it cannot fully serve is a deploy mistake,
/// and failing at boot surfaces it immediately.
///
/// `Lenient` drops the legs it cannot serve, keeps the rest of each route, and
/// starts. It exists because one route table is commonly shared by several
/// processes — a gateway plus in-process consumers — and a leg added for one of
/// them should not take the others down. A route left with no legs disappears
/// from the table, so calling it is a 404 rather than a crash.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProviderValidation {
    #[default]
    Strict,
    Lenient,
}

impl ProviderValidation {
    /// `SYNAPSE_PROVIDER_VALIDATION=lenient` opts in; anything else is strict.
    pub fn from_env(env: &HashMap<String, String>) -> Self {
        match env
            .get("SYNAPSE_PROVIDER_VALIDATION")
            .map(|s| s.trim().to_ascii_lowercase())
            .as_deref()
        {
            Some("lenient") => Self::Lenient,
            _ => Self::Strict,
        }
    }
}

fn lowered(env: &HashMap<String, String>, key: &str) -> Option<String> {
    env.get(key).map(|s| s.trim().to_ascii_lowercase())
}

/// Whether `SYNAPSE_ACCESS_POLICY_PATH` is disabled, optional, or required at startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AccessPolicyMode {
    Disabled,
    #[default]
    Optional,
    Required,
}

impl AccessPolicyMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Optional => "optional",
            Self::Required => "required",
        }
    }

    pub fn from_env(env: &HashMap<String, String>) -> anyhow::Result<Self> {
        let Some(raw) = env
            .get("SYNAPSE_ACCESS_POLICY_MODE")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        else {
            return Ok(Self::Optional);
        };

        match raw.to_ascii_lowercase().as_str() {
            "disabled" => Ok(Self::Disabled),
            "optional" => Ok(Self::Optional),
            "required" => Ok(Self::Required),
            _ => anyhow::bail!(
                "unknown SYNAPSE_ACCESS_POLICY_MODE '{raw}' (disabled|optional|required)"
            ),
        }
    }
}

/// Whether the guardrails file, and every policy a route names, must exist.
/// `Required` (the default) refuses to start when either is missing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GuardrailsMode {
    #[default]
    Required,
    Optional,
}

impl GuardrailsMode {
    /// `SYNAPSE_GUARDRAILS=optional` opts out; anything else is required.
    pub fn from_env(env: &HashMap<String, String>) -> Self {
        match lowered(env, "SYNAPSE_GUARDRAILS").as_deref() {
            Some("optional") => Self::Optional,
            _ => Self::Required,
        }
    }
}

/// Which models the Gemini passthrough forwards. `Routed` (the default)
/// forwards only a route alias or a model that is a Vertex leg of a route.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PassthroughModels {
    #[default]
    Routed,
    Any,
}

impl PassthroughModels {
    /// `SYNAPSE_PASSTHROUGH_MODELS=any` opts out; anything else is routed.
    pub fn from_env(env: &HashMap<String, String>) -> Self {
        match lowered(env, "SYNAPSE_PASSTHROUGH_MODELS").as_deref() {
            Some("any") => Self::Any,
            _ => Self::Routed,
        }
    }
}

pub const DEFAULT_ADMIN_ADDR: &str = "127.0.0.1:8081";

/// Where the A2A admin routes are served: their own listener, or merged onto
/// the API app.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdminAddr {
    Shared,
    Listen(String),
}

impl AdminAddr {
    /// `SYNAPSE_ADMIN_ADDR=shared` merges; any other non-blank value is a
    /// listen address; unset means `127.0.0.1:8081`.
    pub fn from_env(env: &HashMap<String, String>) -> Self {
        match env
            .get("SYNAPSE_ADMIN_ADDR")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            Some(s) if s.eq_ignore_ascii_case("shared") => Self::Shared,
            Some(s) => Self::Listen(s.to_string()),
            None => Self::Listen(DEFAULT_ADMIN_ADDR.to_string()),
        }
    }
}

/// Inbound authentication mode for gateway HTTP routes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AuthMode {
    #[default]
    Disabled,
    Permissive,
    Strict,
}

impl AuthMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Permissive => "permissive",
            Self::Strict => "strict",
        }
    }

    pub fn from_env(env: &HashMap<String, String>) -> anyhow::Result<Self> {
        let Some(raw) = env
            .get("SYNAPSE_AUTH_MODE")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        else {
            return Ok(Self::Disabled);
        };

        match raw.to_ascii_lowercase().as_str() {
            "disabled" => Ok(Self::Disabled),
            "permissive" => Ok(Self::Permissive),
            "strict" => Ok(Self::Strict),
            _ => anyhow::bail!("unknown SYNAPSE_AUTH_MODE '{raw}' (disabled|permissive|strict)"),
        }
    }
}

/// Workload identity, mTLS, built-in STS, and OIDC JWKS configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentitySettings {
    pub mode: AuthMode,
    pub public_url: Option<String>,
    pub spiffe_dir: Option<String>,
    pub tls_cert_path: Option<String>,
    pub tls_key_path: Option<String>,
    pub spiffe_bundle_path: Option<String>,
    pub spiffe_trust_domains: Vec<String>,
    pub sts_signing_key_path: Option<String>,
    pub sts_ephemeral_key: bool,
    pub sts_issuer: String,
    pub sts_trusted_agents: Vec<String>,
    pub oidc_jwks_url: Option<String>,
    pub oidc_issuer: Option<String>,
    pub oidc_audience: Option<String>,
}

impl Default for IdentitySettings {
    fn default() -> Self {
        Self {
            mode: AuthMode::Disabled,
            public_url: None,
            spiffe_dir: None,
            tls_cert_path: None,
            tls_key_path: None,
            spiffe_bundle_path: None,
            spiffe_trust_domains: Vec::new(),
            sts_signing_key_path: None,
            sts_ephemeral_key: false,
            sts_issuer: "synapse-sts".to_string(),
            sts_trusted_agents: vec!["*".to_string()],
            oidc_jwks_url: None,
            oidc_issuer: None,
            oidc_audience: None,
        }
    }
}

impl IdentitySettings {
    pub fn from_env(env: &HashMap<String, String>) -> anyhow::Result<Self> {
        let get = |k: &str| {
            env.get(k)
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        };

        let mode = AuthMode::from_env(env)?;
        let public_url = get("SYNAPSE_PUBLIC_URL")
            .map(|raw| validate_public_url(&raw))
            .transpose()?;
        let spiffe_dir = get("SYNAPSE_SPIFFE_DIR");
        let tls_cert_path = get("SYNAPSE_TLS_CERT_PATH");
        let tls_key_path = get("SYNAPSE_TLS_KEY_PATH");
        let spiffe_bundle_path = get("SYNAPSE_SPIFFE_BUNDLE_PATH");
        let spiffe_trust_domains: Vec<String> = get("SYNAPSE_SPIFFE_TRUST_DOMAINS")
            .map(|raw| {
                raw.split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();

        let sts_signing_key_path = get("SYNAPSE_STS_SIGNING_KEY_PATH");
        let sts_ephemeral_key = matches!(
            lowered(env, "SYNAPSE_STS_EPHEMERAL_KEY").as_deref(),
            Some("true" | "1")
        );
        let sts_issuer = get("SYNAPSE_STS_ISSUER").unwrap_or_else(|| "synapse-sts".to_string());
        let sts_trusted_agents = match get("SYNAPSE_STS_TRUSTED_AGENTS") {
            None => vec!["*".to_string()],
            Some(raw) if raw.eq_ignore_ascii_case("none") => Vec::new(),
            Some(raw) => raw
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect(),
        };

        let oidc_jwks_url = get("SYNAPSE_OIDC_JWKS_URL");
        let oidc_issuer = get("SYNAPSE_OIDC_ISSUER");
        let oidc_audience = get("SYNAPSE_OIDC_AUDIENCE");

        if spiffe_dir.is_none() {
            if tls_cert_path.is_some() != tls_key_path.is_some() {
                anyhow::bail!(
                    "SYNAPSE_TLS_CERT_PATH and SYNAPSE_TLS_KEY_PATH must both be set when configuring explicit TLS credentials without SYNAPSE_SPIFFE_DIR"
                );
            }
            if spiffe_bundle_path.is_some() && tls_cert_path.is_none() {
                anyhow::bail!(
                    "SYNAPSE_SPIFFE_BUNDLE_PATH requires SYNAPSE_TLS_CERT_PATH and SYNAPSE_TLS_KEY_PATH (or SYNAPSE_SPIFFE_DIR)"
                );
            }
        }
        if (spiffe_dir.is_some() || spiffe_bundle_path.is_some()) && spiffe_trust_domains.is_empty()
        {
            anyhow::bail!(
                "SPIFFE mTLS configuration requires non-empty SYNAPSE_SPIFFE_TRUST_DOMAINS"
            );
        }
        if oidc_jwks_url.is_some() && oidc_issuer.is_none() {
            anyhow::bail!("SYNAPSE_OIDC_ISSUER is required when SYNAPSE_OIDC_JWKS_URL is set");
        }

        let sts_enabled = sts_signing_key_path.is_some() || sts_ephemeral_key;
        if mode == AuthMode::Strict && !sts_enabled && oidc_jwks_url.is_none() {
            anyhow::bail!(
                "SYNAPSE_AUTH_MODE=strict requires SYNAPSE_STS_SIGNING_KEY_PATH, SYNAPSE_STS_EPHEMERAL_KEY=true, or SYNAPSE_OIDC_JWKS_URL"
            );
        }

        Ok(Self {
            mode,
            public_url,
            spiffe_dir,
            tls_cert_path,
            tls_key_path,
            spiffe_bundle_path,
            spiffe_trust_domains,
            sts_signing_key_path,
            sts_ephemeral_key,
            sts_issuer,
            sts_trusted_agents,
            oidc_jwks_url,
            oidc_issuer,
            oidc_audience,
        })
    }
}

/// Validate and normalize an HTTP(S) base URL (`http` or `https`, non-empty host,
/// no userinfo, query, fragment, or control characters), trimming trailing `/`.
fn validate_base_http_url(raw: &str, var_name: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed
            .bytes()
            .any(|b| b <= 0x20 || b >= 0x7f || matches!(b, b'?' | b'#' | b'@' | b'\\'))
    {
        anyhow::bail!(
            "invalid {var_name} '{raw}': must not contain userinfo, query, fragment, or control characters"
        );
    }

    let parsed = reqwest::Url::parse(trimmed)
        .map_err(|e| anyhow::anyhow!("invalid {var_name} '{raw}': {e}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        anyhow::bail!(
            "invalid {var_name} '{raw}': scheme must be 'http' or 'https', got '{}'",
            parsed.scheme()
        );
    }
    if parsed.host_str().is_none_or(str::is_empty) {
        anyhow::bail!("invalid {var_name} '{raw}': missing host");
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        anyhow::bail!("invalid {var_name} '{raw}': must not contain userinfo, query, or fragment");
    }

    Ok(trimmed.trim_end_matches('/').to_string())
}

/// Validate and normalize `SYNAPSE_PUBLIC_URL` (`http` or `https`, non-empty host, no userinfo,
/// query, or fragment).
pub fn validate_public_url(raw: &str) -> anyhow::Result<String> {
    validate_base_http_url(raw, "SYNAPSE_PUBLIC_URL")
}

fn parse_bool_env(env: &HashMap<String, String>, key: &str, default: bool) -> anyhow::Result<bool> {
    let Some(raw) = env.get(key).map(|s| s.trim()).filter(|s| !s.is_empty()) else {
        return Ok(default);
    };
    match raw.to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => anyhow::bail!("unknown {key} '{raw}' (true|false)"),
    }
}

fn resolve_k8s_api_url(
    env: &HashMap<String, String>,
    k8s_watch: bool,
) -> anyhow::Result<Option<String>> {
    if let Some(explicit) = env
        .get("SYNAPSE_K8S_API_URL")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        return validate_base_http_url(explicit, "SYNAPSE_K8S_API_URL").map(Some);
    }
    if !k8s_watch {
        return Ok(None);
    }
    if let Some(host_raw) = env
        .get("KUBERNETES_SERVICE_HOST")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        let host = if host_raw.contains(':') && !host_raw.starts_with('[') {
            format!("[{host_raw}]")
        } else {
            host_raw.to_string()
        };
        let port = env
            .get("KUBERNETES_SERVICE_PORT")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .unwrap_or("443");
        let candidate = format!("https://{host}:{port}");
        return validate_base_http_url(&candidate, "KUBERNETES_SERVICE_HOST").map(Some);
    }
    anyhow::bail!("SYNAPSE_K8S_WATCH=true requires SYNAPSE_K8S_API_URL or KUBERNETES_SERVICE_HOST")
}

/// Resolve the GCP project id for Vertex from an env map.
/// `VERTEX_PROJECT_ID` is preferred; `VERTEX_PROJECT` is accepted for compatibility.
pub fn vertex_project_from_env(env: &HashMap<String, String>) -> Option<String> {
    ["VERTEX_PROJECT_ID", "VERTEX_PROJECT"]
        .into_iter()
        .find_map(|key| {
            env.get(key)
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
}

impl Config {
    pub fn from_env_map(env: &HashMap<String, String>) -> anyhow::Result<Self> {
        let get = |k: &str| env.get(k).cloned().filter(|s| !s.trim().is_empty());
        let get_or = |k: &str, d: &str| get(k).unwrap_or_else(|| d.to_string());
        let backends_raw = get("SYNAPSE_LEDGER_BACKENDS")
            .or_else(|| get("SYNAPSE_LEDGER_BACKEND"))
            .unwrap_or_else(|| "sqlite".to_string());
        let ledger_backends = parse_ledger_backends(&backends_raw)?;
        let config_watch = parse_bool_env(env, "SYNAPSE_CONFIG_WATCH", false)?;
        let config_watch_secs: u64 = get_or("SYNAPSE_CONFIG_WATCH_INTERVAL_SECS", "5")
            .trim()
            .parse()
            .map_err(|e| anyhow::anyhow!("SYNAPSE_CONFIG_WATCH_INTERVAL_SECS: {e}"))?;
        anyhow::ensure!(
            config_watch_secs > 0,
            "SYNAPSE_CONFIG_WATCH_INTERVAL_SECS must be >= 1, got 0"
        );
        let k8s_watch = parse_bool_env(env, "SYNAPSE_K8S_WATCH", false)?;
        let k8s_api_url = resolve_k8s_api_url(env, k8s_watch)?;
        let k8s_namespace = env
            .get("SYNAPSE_K8S_NAMESPACE")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let shutdown_secs: u64 = get_or("SYNAPSE_SHUTDOWN_TIMEOUT_SECS", "30")
            .trim()
            .parse()
            .map_err(|e| anyhow::anyhow!("SYNAPSE_SHUTDOWN_TIMEOUT_SECS: {e}"))?;
        anyhow::ensure!(
            (1..=3600).contains(&shutdown_secs),
            "SYNAPSE_SHUTDOWN_TIMEOUT_SECS must be in 1..=3600, got {shutdown_secs}"
        );
        let quota_sync_secs: u64 = get_or("SYNAPSE_QUOTA_SYNC_SECS", "10")
            .trim()
            .parse()
            .map_err(|e| anyhow::anyhow!("SYNAPSE_QUOTA_SYNC_SECS: {e}"))?;
        anyhow::ensure!(
            quota_sync_secs <= 3600,
            "SYNAPSE_QUOTA_SYNC_SECS must be in 0..=3600, got {quota_sync_secs}"
        );
        let tasks_mode = crate::tasks::TasksMode::from_env(env)?;
        let tasks_backend = env
            .get("SYNAPSE_TASKS_BACKEND")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(parse_task_backend)
            .transpose()?;
        anyhow::ensure!(
            tasks_mode == crate::tasks::TasksMode::Disabled || tasks_backend.is_some(),
            "SYNAPSE_TASKS_MODE={} requires SYNAPSE_TASKS_BACKEND (sqlite|postgres)",
            tasks_mode.as_str()
        );
        let tasks_dsn = env
            .get("SYNAPSE_TASKS_DSN")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let tasks_limits = crate::tasks::TaskLimits::from_env(env)?;
        let tasks_push_allowlist = parse_tasks_push_allowlist(env)?;
        Ok(Self {
            addr: get_or("SYNAPSE_ADDR", "0.0.0.0:8080"),
            metrics_addr: get_or("SYNAPSE_METRICS_ADDR", "0.0.0.0:9090"),
            routes_path: get_or("SYNAPSE_ROUTES_PATH", "config/routes.toml"),
            pricing_path: get_or("SYNAPSE_PRICING_PATH", "config/pricing.toml"),
            guardrails_path: get_or("SYNAPSE_GUARDRAILS_PATH", "config/guardrails.toml"),
            a2a_path: get_or("SYNAPSE_A2A_PATH", "config/a2a.toml"),
            mcp_path: get_or("SYNAPSE_MCP_PATH", "config/mcp.toml"),
            access_policy_path: get_or("SYNAPSE_ACCESS_POLICY_PATH", "config/access_policy.toml"),
            access_policy_mode: AccessPolicyMode::from_env(env)?,
            extensions_path: get_or("SYNAPSE_EXTENSIONS_PATH", "config/extensions.toml"),
            extensions_mode: crate::extensions::ExtensionsMode::from_env(env)?,
            quotas_path: get_or("SYNAPSE_QUOTAS_PATH", "config/quotas.toml"),
            quotas_mode: crate::quotas::QuotasMode::from_env(env)?,
            quota_sync_interval: Duration::from_secs(quota_sync_secs),
            tasks_mode,
            tasks_backend,
            tasks_dsn,
            tasks_limits,
            tasks_push_allowlist,
            ai_task_types_path: get_or("SYNAPSE_AI_TASK_TYPES_PATH", "config/ai_task_types.toml"),
            harnesses_path: get_or("SYNAPSE_HARNESSES_PATH", "config/harnesses.toml"),
            config_watch,
            config_watch_interval: Duration::from_secs(config_watch_secs),
            k8s_watch,
            k8s_api_url,
            k8s_namespace,
            k8s_token_path: env
                .get("SYNAPSE_K8S_TOKEN_PATH")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or("/var/run/secrets/kubernetes.io/serviceaccount/token")
                .to_string(),
            k8s_ca_path: env
                .get("SYNAPSE_K8S_CA_PATH")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
                .to_string(),
            shutdown_timeout: Duration::from_secs(shutdown_secs),
            ledger_backends,
            default_tenant: get_or("SYNAPSE_DEFAULT_TENANT", "unattributed"),
            request_timeout: Duration::from_secs(
                get_or("SYNAPSE_REQUEST_TIMEOUT_SECS", "120")
                    .parse()
                    .map_err(|e| anyhow::anyhow!("SYNAPSE_REQUEST_TIMEOUT_SECS: {e}"))?,
            ),
            stream_idle_timeout: Duration::from_secs(
                get_or("SYNAPSE_STREAM_IDLE_TIMEOUT_SECS", "60")
                    .parse()
                    .map_err(|e| anyhow::anyhow!("SYNAPSE_STREAM_IDLE_TIMEOUT_SECS: {e}"))?,
            ),
            embed_default_input_per_mtok: get_or(
                "SYNAPSE_EMBED_DEFAULT_INPUT_PRICE_PER_MTOK",
                "0.10",
            )
            .parse()
            .unwrap_or(0.10),
            env: env.clone(),
            provider_validation: ProviderValidation::from_env(env),
            guardrails_mode: GuardrailsMode::from_env(env),
            passthrough_models: PassthroughModels::from_env(env),
            admin_addr: AdminAddr::from_env(env),
            identity: IdentitySettings::from_env(env)?,
            log_format: LogFormat::from_env(env)?,
            access_log: parse_bool_env(env, "SYNAPSE_ACCESS_LOG", false)?,
            otel_traces_sampler: OtelTracesSampler::from_env(env)?,
            otlp_traces_endpoint: resolve_otlp_traces_endpoint(env)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_validation_defaults_to_strict_and_opts_in_on_lenient() {
        let cases = [
            (vec![], ProviderValidation::Strict),
            (
                vec![("SYNAPSE_PROVIDER_VALIDATION", "lenient")],
                ProviderValidation::Lenient,
            ),
            (
                vec![("SYNAPSE_PROVIDER_VALIDATION", "  LENIENT  ")],
                ProviderValidation::Lenient,
            ),
            (
                vec![("SYNAPSE_PROVIDER_VALIDATION", "strict")],
                ProviderValidation::Strict,
            ),
            // An unrecognised value must not silently loosen validation.
            (
                vec![("SYNAPSE_PROVIDER_VALIDATION", "yes")],
                ProviderValidation::Strict,
            ),
        ];
        for (pairs, want) in cases {
            let e = env(&pairs);
            assert_eq!(ProviderValidation::from_env(&e), want, "for {pairs:?}");
            assert_eq!(Config::from_env_map(&e).unwrap().provider_validation, want);
        }
    }

    fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn vertex_project_from_env_prefers_project_id() {
        let env = env(&[
            ("VERTEX_PROJECT_ID", "from-id"),
            ("VERTEX_PROJECT", "from-legacy"),
        ]);
        assert_eq!(vertex_project_from_env(&env).as_deref(), Some("from-id"));
    }

    #[test]
    fn vertex_project_from_env_falls_back_to_vertex_project() {
        let env = env(&[("VERTEX_PROJECT", "legacy-only")]);
        assert_eq!(
            vertex_project_from_env(&env).as_deref(),
            Some("legacy-only")
        );
    }

    #[test]
    fn vertex_project_from_env_ignores_blank_values() {
        let env = env(&[("VERTEX_PROJECT_ID", "  "), ("VERTEX_PROJECT", "ok")]);
        assert_eq!(vertex_project_from_env(&env).as_deref(), Some("ok"));
    }

    #[test]
    fn defaults_apply_when_env_empty() {
        let c = Config::from_env_map(&env(&[])).unwrap();
        assert_eq!(c.addr, "0.0.0.0:8080");
        assert_eq!(c.ledger_backends, vec![LedgerBackend::Sqlite]);
        assert_eq!(c.default_tenant, "unattributed");
    }

    #[test]
    fn env_overrides_and_validates_backend() {
        let c = Config::from_env_map(&env(&[("SYNAPSE_LEDGER_BACKEND", "postgres")])).unwrap();
        assert_eq!(c.ledger_backends, vec![LedgerBackend::Postgres]);
        let err = Config::from_env_map(&env(&[("SYNAPSE_LEDGER_BACKEND", "mysql")])).unwrap_err();
        assert!(err.to_string().contains("sqlite|postgres"));
    }

    #[test]
    fn parses_stream_timeouts() {
        let c = Config::from_env_map(&env(&[
            ("SYNAPSE_REQUEST_TIMEOUT_SECS", "30"),
            ("SYNAPSE_STREAM_IDLE_TIMEOUT_SECS", "45"),
        ]))
        .unwrap();
        assert_eq!(c.request_timeout, std::time::Duration::from_secs(30));
        assert_eq!(c.stream_idle_timeout, std::time::Duration::from_secs(45));
    }

    #[test]
    fn parses_backend_list() {
        let c =
            Config::from_env_map(&env(&[("SYNAPSE_LEDGER_BACKENDS", "postgres, pubsub")])).unwrap();
        assert_eq!(
            c.ledger_backends,
            vec![LedgerBackend::Postgres, LedgerBackend::Pubsub]
        );
    }

    #[test]
    fn singular_backend_is_back_compat() {
        let c = Config::from_env_map(&env(&[("SYNAPSE_LEDGER_BACKEND", "sns")])).unwrap();
        assert_eq!(c.ledger_backends, vec![LedgerBackend::Sns]);
    }

    #[test]
    fn defaults_to_sqlite_list() {
        let c = Config::from_env_map(&env(&[])).unwrap();
        assert_eq!(c.ledger_backends, vec![LedgerBackend::Sqlite]);
    }

    #[test]
    fn rejects_unknown_and_duplicate_backends() {
        assert!(Config::from_env_map(&env(&[("SYNAPSE_LEDGER_BACKENDS", "mysql")])).is_err());
        assert!(
            Config::from_env_map(&env(&[("SYNAPSE_LEDGER_BACKENDS", "pubsub,pubsub")])).is_err()
        );
    }

    #[test]
    fn guardrails_path_defaults_and_overrides() {
        let c = Config::from_env_map(&env(&[])).unwrap();
        assert_eq!(c.guardrails_path, "config/guardrails.toml");
        let c = Config::from_env_map(&env(&[("SYNAPSE_GUARDRAILS_PATH", "/etc/g.toml")])).unwrap();
        assert_eq!(c.guardrails_path, "/etc/g.toml");
    }

    #[test]
    fn a2a_path_defaults_and_overrides() {
        let c = Config::from_env_map(&env(&[])).unwrap();
        assert_eq!(c.a2a_path, "config/a2a.toml");
        let c = Config::from_env_map(&env(&[("SYNAPSE_A2A_PATH", "/etc/a2a.toml")])).unwrap();
        assert_eq!(c.a2a_path, "/etc/a2a.toml");
    }

    #[test]
    fn mcp_and_access_policy_paths_default_and_override() {
        let c = Config::from_env_map(&env(&[])).unwrap();
        assert_eq!(c.mcp_path, "config/mcp.toml");
        assert_eq!(c.access_policy_path, "config/access_policy.toml");

        let c = Config::from_env_map(&env(&[
            ("SYNAPSE_MCP_PATH", "   "),
            ("SYNAPSE_ACCESS_POLICY_PATH", "   "),
        ]))
        .unwrap();
        assert_eq!(c.mcp_path, "config/mcp.toml");
        assert_eq!(c.access_policy_path, "config/access_policy.toml");

        let c = Config::from_env_map(&env(&[
            ("SYNAPSE_MCP_PATH", "/etc/synapse/mcp.toml"),
            (
                "SYNAPSE_ACCESS_POLICY_PATH",
                "/etc/synapse/access_policy.toml",
            ),
        ]))
        .unwrap();
        assert_eq!(c.mcp_path, "/etc/synapse/mcp.toml");
        assert_eq!(c.access_policy_path, "/etc/synapse/access_policy.toml");
    }

    #[test]
    fn access_policy_mode_parses_and_fails_fast_on_typo() {
        for (pairs, want, label) in [
            (vec![], AccessPolicyMode::Optional, "optional"),
            (
                vec![("SYNAPSE_ACCESS_POLICY_MODE", "   ")],
                AccessPolicyMode::Optional,
                "optional",
            ),
            (
                vec![("SYNAPSE_ACCESS_POLICY_MODE", "optional")],
                AccessPolicyMode::Optional,
                "optional",
            ),
            (
                vec![("SYNAPSE_ACCESS_POLICY_MODE", " OPTIONAL ")],
                AccessPolicyMode::Optional,
                "optional",
            ),
            (
                vec![("SYNAPSE_ACCESS_POLICY_MODE", "disabled")],
                AccessPolicyMode::Disabled,
                "disabled",
            ),
            (
                vec![("SYNAPSE_ACCESS_POLICY_MODE", " Disabled ")],
                AccessPolicyMode::Disabled,
                "disabled",
            ),
            (
                vec![("SYNAPSE_ACCESS_POLICY_MODE", "required")],
                AccessPolicyMode::Required,
                "required",
            ),
            (
                vec![("SYNAPSE_ACCESS_POLICY_MODE", " REQUIRED ")],
                AccessPolicyMode::Required,
                "required",
            ),
        ] {
            let e = env(&pairs);
            let parsed = AccessPolicyMode::from_env(&e).unwrap();
            assert_eq!(parsed, want, "for {pairs:?}");
            assert_eq!(parsed.as_str(), label, "for {pairs:?}");
            assert_eq!(Config::from_env_map(&e).unwrap().access_policy_mode, want);
        }

        let err = AccessPolicyMode::from_env(&env(&[("SYNAPSE_ACCESS_POLICY_MODE", "requried")]))
            .unwrap_err();
        assert!(
            err.to_string().contains(
                "unknown SYNAPSE_ACCESS_POLICY_MODE 'requried' (disabled|optional|required)"
            ),
            "unexpected error: {err}"
        );
        assert!(Config::from_env_map(&env(&[("SYNAPSE_ACCESS_POLICY_MODE", "strict")])).is_err());
    }

    #[test]
    fn extensions_path_and_mode_default_override_and_fail_fast_on_typo() {
        use crate::extensions::ExtensionsMode;

        let def = Config::from_env_map(&env(&[])).unwrap();
        assert_eq!(def.extensions_path, "config/extensions.toml");
        assert_eq!(def.extensions_mode, ExtensionsMode::Optional);

        let blank = Config::from_env_map(&env(&[
            ("SYNAPSE_EXTENSIONS_PATH", "   "),
            ("SYNAPSE_EXTENSIONS_MODE", "   "),
        ]))
        .unwrap();
        assert_eq!(blank.extensions_path, "config/extensions.toml");
        assert_eq!(blank.extensions_mode, ExtensionsMode::Optional);

        let custom = Config::from_env_map(&env(&[
            ("SYNAPSE_EXTENSIONS_PATH", "/etc/synapse/extensions.toml"),
            ("SYNAPSE_EXTENSIONS_MODE", " REQUIRED "),
        ]))
        .unwrap();
        assert_eq!(custom.extensions_path, "/etc/synapse/extensions.toml");
        assert_eq!(custom.extensions_mode, ExtensionsMode::Required);

        let disabled =
            Config::from_env_map(&env(&[("SYNAPSE_EXTENSIONS_MODE", "disabled")])).unwrap();
        assert_eq!(disabled.extensions_mode, ExtensionsMode::Disabled);

        let err =
            Config::from_env_map(&env(&[("SYNAPSE_EXTENSIONS_MODE", "requried")])).unwrap_err();
        assert!(
            err.to_string().contains(
                "unknown SYNAPSE_EXTENSIONS_MODE 'requried' (disabled|optional|required)"
            ),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn ai_task_types_path_defaults_and_overrides() {
        let c = Config::from_env_map(&env(&[])).unwrap();
        assert_eq!(c.ai_task_types_path, "config/ai_task_types.toml");
        let c =
            Config::from_env_map(&env(&[("SYNAPSE_AI_TASK_TYPES_PATH", "/etc/ai.toml")])).unwrap();
        assert_eq!(c.ai_task_types_path, "/etc/ai.toml");
    }

    #[test]
    fn shipped_ai_task_types_sample_parses_and_covers_known_aliases() {
        let content = std::fs::read_to_string("config/ai_task_types.toml")
            .expect("config/ai_task_types.toml should exist");
        let table = crate::ai_task_type::AiTaskTypeTable::from_toml_str(&content).unwrap();
        assert_eq!(table.resolve("conversation"), "conversation");
        // An alias absent from the shipped taxonomy still resolves, to the default.
        assert_eq!(table.resolve("no-such-alias"), "simple");
    }

    #[test]
    fn shipped_guardrails_sample_builds_an_engine() {
        let content = std::fs::read_to_string("config/guardrails.toml")
            .expect("config/guardrails.toml should exist");
        let cfg = crate::guard::GuardrailsConfig::from_toml_str(&content).unwrap();
        crate::guard::GuardEngine::from_config(&cfg).expect("sample policies must compile");
    }

    #[test]
    fn guardrails_mode_defaults_to_required_and_opts_out_on_optional() {
        for (pairs, want) in [
            (vec![], GuardrailsMode::Required),
            (
                vec![("SYNAPSE_GUARDRAILS", "optional")],
                GuardrailsMode::Optional,
            ),
            (
                vec![("SYNAPSE_GUARDRAILS", "  OPTIONAL ")],
                GuardrailsMode::Optional,
            ),
            (
                vec![("SYNAPSE_GUARDRAILS", "required")],
                GuardrailsMode::Required,
            ),
            (
                vec![("SYNAPSE_GUARDRAILS", "off")],
                GuardrailsMode::Required,
            ),
        ] {
            let e = env(&pairs);
            assert_eq!(GuardrailsMode::from_env(&e), want, "for {pairs:?}");
            assert_eq!(Config::from_env_map(&e).unwrap().guardrails_mode, want);
        }
    }

    #[test]
    fn passthrough_models_defaults_to_routed_and_opts_out_on_any() {
        for (pairs, want) in [
            (vec![], PassthroughModels::Routed),
            (
                vec![("SYNAPSE_PASSTHROUGH_MODELS", "any")],
                PassthroughModels::Any,
            ),
            (
                vec![("SYNAPSE_PASSTHROUGH_MODELS", " Any ")],
                PassthroughModels::Any,
            ),
            (
                vec![("SYNAPSE_PASSTHROUGH_MODELS", "routed")],
                PassthroughModels::Routed,
            ),
            (
                vec![("SYNAPSE_PASSTHROUGH_MODELS", "all")],
                PassthroughModels::Routed,
            ),
        ] {
            let e = env(&pairs);
            assert_eq!(PassthroughModels::from_env(&e), want, "for {pairs:?}");
            assert_eq!(Config::from_env_map(&e).unwrap().passthrough_models, want);
        }
    }

    #[test]
    fn admin_addr_defaults_to_loopback_and_shared_merges() {
        for (pairs, want) in [
            (vec![], AdminAddr::Listen(DEFAULT_ADMIN_ADDR.into())),
            (
                vec![("SYNAPSE_ADMIN_ADDR", "  ")],
                AdminAddr::Listen(DEFAULT_ADMIN_ADDR.into()),
            ),
            (vec![("SYNAPSE_ADMIN_ADDR", "shared")], AdminAddr::Shared),
            (vec![("SYNAPSE_ADMIN_ADDR", " SHARED ")], AdminAddr::Shared),
            (
                vec![("SYNAPSE_ADMIN_ADDR", "0.0.0.0:9091")],
                AdminAddr::Listen("0.0.0.0:9091".into()),
            ),
        ] {
            let e = env(&pairs);
            assert_eq!(AdminAddr::from_env(&e), want, "for {pairs:?}");
            assert_eq!(Config::from_env_map(&e).unwrap().admin_addr, want);
        }
    }

    #[test]
    fn auth_mode_parses_and_fails_fast_on_typo() {
        for (pairs, want, label) in [
            (vec![], AuthMode::Disabled, "disabled"),
            (
                vec![("SYNAPSE_AUTH_MODE", "   ")],
                AuthMode::Disabled,
                "disabled",
            ),
            (
                vec![("SYNAPSE_AUTH_MODE", "disabled")],
                AuthMode::Disabled,
                "disabled",
            ),
            (
                vec![("SYNAPSE_AUTH_MODE", " Permissive ")],
                AuthMode::Permissive,
                "permissive",
            ),
        ] {
            let e = env(&pairs);
            let parsed = AuthMode::from_env(&e).unwrap();
            assert_eq!(parsed, want);
            assert_eq!(parsed.as_str(), label);
            assert_eq!(Config::from_env_map(&e).unwrap().identity.mode, want);
        }

        assert_eq!(
            AuthMode::from_env(&env(&[("SYNAPSE_AUTH_MODE", "STRICT")])).unwrap(),
            AuthMode::Strict
        );
        assert_eq!(AuthMode::Strict.as_str(), "strict");

        let err = AuthMode::from_env(&env(&[("SYNAPSE_AUTH_MODE", "strcit")])).unwrap_err();
        assert!(
            err.to_string()
                .contains("unknown SYNAPSE_AUTH_MODE 'strcit' (disabled|permissive|strict)"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn identity_settings_validates_strict_tls_oidc_and_trusted_agents() {
        // Defaults when unset.
        let def = IdentitySettings::from_env(&env(&[])).unwrap();
        assert_eq!(def, IdentitySettings::default());
        assert_eq!(def.sts_issuer, "synapse-sts");
        assert_eq!(def.sts_trusted_agents, vec!["*".to_string()]);

        // Strict mode without STS or OIDC JWKS must fail fast.
        let err = IdentitySettings::from_env(&env(&[("SYNAPSE_AUTH_MODE", "strict")])).unwrap_err();
        assert!(
            err.to_string().contains(
                "SYNAPSE_AUTH_MODE=strict requires SYNAPSE_STS_SIGNING_KEY_PATH, SYNAPSE_STS_EPHEMERAL_KEY=true, or SYNAPSE_OIDC_JWKS_URL"
            ),
            "unexpected error: {err}"
        );

        // Strict mode succeeds when ephemeral STS key is enabled, and "none" clears trusted_agents.
        let strict_sts = IdentitySettings::from_env(&env(&[
            ("SYNAPSE_AUTH_MODE", "strict"),
            ("SYNAPSE_STS_EPHEMERAL_KEY", "true"),
            ("SYNAPSE_STS_TRUSTED_AGENTS", "none"),
            (
                "SYNAPSE_SPIFFE_DIR",
                "/var/run/secrets/workload-spiffe-credentials",
            ),
            (
                "SYNAPSE_SPIFFE_TRUST_DOMAINS",
                " prod.synapse.local , stage.synapse.local ",
            ),
        ]))
        .unwrap();
        assert_eq!(strict_sts.mode, AuthMode::Strict);
        assert!(strict_sts.sts_ephemeral_key);
        assert!(strict_sts.sts_trusted_agents.is_empty());
        assert_eq!(
            strict_sts.spiffe_trust_domains,
            vec![
                "prod.synapse.local".to_string(),
                "stage.synapse.local".to_string()
            ]
        );

        // Partial TLS paths fail fast.
        let tls_err =
            IdentitySettings::from_env(&env(&[("SYNAPSE_TLS_CERT_PATH", "/etc/tls/cert.pem")]))
                .unwrap_err();
        assert!(tls_err.to_string().contains("SYNAPSE_TLS_KEY_PATH"));

        // Bundle path without cert/key or spiffe_dir fails fast, while bundle override WITH spiffe_dir succeeds.
        let bundle_err = IdentitySettings::from_env(&env(&[
            ("SYNAPSE_SPIFFE_BUNDLE_PATH", "/etc/tls/bundle.pem"),
            ("SYNAPSE_SPIFFE_TRUST_DOMAINS", "prod.synapse.local"),
        ]))
        .unwrap_err();
        assert!(bundle_err
            .to_string()
            .contains("SYNAPSE_SPIFFE_BUNDLE_PATH"));

        let bundle_override = IdentitySettings::from_env(&env(&[
            ("SYNAPSE_SPIFFE_DIR", "/var/run/spire"),
            ("SYNAPSE_SPIFFE_BUNDLE_PATH", "/etc/tls/custom-bundle.pem"),
            ("SYNAPSE_SPIFFE_TRUST_DOMAINS", "prod.synapse.local"),
        ]))
        .unwrap();
        assert_eq!(
            bundle_override.spiffe_bundle_path.as_deref(),
            Some("/etc/tls/custom-bundle.pem")
        );

        // OIDC JWKS URL without OIDC issuer fails fast.
        let oidc_err = IdentitySettings::from_env(&env(&[(
            "SYNAPSE_OIDC_JWKS_URL",
            "https://idp.example.com/.well-known/jwks.json",
        )]))
        .unwrap_err();
        assert!(oidc_err.to_string().contains("SYNAPSE_OIDC_ISSUER"));

        // SYNAPSE_PUBLIC_URL is validated even when STS is disabled.
        for bad_url in [
            "ftp://gateway.example.com",
            "https://user:pass@gateway.example.com",
            "https://gateway.example.com?foo=bar",
            "https://gateway.example.com?",
            "https://gateway.example.com#frag",
        ] {
            let err =
                IdentitySettings::from_env(&env(&[("SYNAPSE_PUBLIC_URL", bad_url)])).unwrap_err();
            assert!(
                err.to_string().contains("SYNAPSE_PUBLIC_URL"),
                "for '{bad_url}': {err}"
            );
        }
        let valid_pub = IdentitySettings::from_env(&env(&[(
            "SYNAPSE_PUBLIC_URL",
            "https://gateway.example.com:8443/",
        )]))
        .unwrap();
        assert_eq!(
            valid_pub.public_url.as_deref(),
            Some("https://gateway.example.com:8443")
        );
    }

    #[test]
    fn reload_k8s_and_shutdown_settings_parse_and_validate() {
        let def = Config::from_env_map(&env(&[])).unwrap();
        assert_eq!(def.harnesses_path, "config/harnesses.toml");
        assert!(!def.config_watch);
        assert_eq!(def.config_watch_interval, Duration::from_secs(5));
        assert!(!def.k8s_watch);
        assert_eq!(def.k8s_api_url, None);
        assert_eq!(def.k8s_namespace, None);
        assert_eq!(
            def.k8s_token_path,
            "/var/run/secrets/kubernetes.io/serviceaccount/token"
        );
        assert_eq!(
            def.k8s_ca_path,
            "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
        );
        assert_eq!(def.shutdown_timeout, Duration::from_secs(30));

        // Boolean variants and error on unknown values.
        for val in ["true", "TRUE", "1"] {
            assert!(
                Config::from_env_map(&env(&[("SYNAPSE_CONFIG_WATCH", val)]))
                    .unwrap()
                    .config_watch
            );
        }
        for val in ["false", "FALSE", "0", "  "] {
            assert!(
                !Config::from_env_map(&env(&[("SYNAPSE_CONFIG_WATCH", val)]))
                    .unwrap()
                    .config_watch
            );
        }
        let watch_err = Config::from_env_map(&env(&[("SYNAPSE_CONFIG_WATCH", "yes")])).unwrap_err();
        assert!(watch_err
            .to_string()
            .contains("unknown SYNAPSE_CONFIG_WATCH 'yes' (true|false)"));

        assert!(
            Config::from_env_map(&env(&[("SYNAPSE_CONFIG_WATCH_INTERVAL_SECS", "0")])).is_err()
        );
        assert!(
            Config::from_env_map(&env(&[("SYNAPSE_CONFIG_WATCH_INTERVAL_SECS", "abc")])).is_err()
        );

        // K8s watch URL resolution: explicit URL, in-cluster IPv4, IPv6, and missing host error.
        let k8s_missing = Config::from_env_map(&env(&[("SYNAPSE_K8S_WATCH", "true")])).unwrap_err();
        assert!(k8s_missing.to_string().contains(
            "SYNAPSE_K8S_WATCH=true requires SYNAPSE_K8S_API_URL or KUBERNETES_SERVICE_HOST"
        ));

        let k8s_ipv4 = Config::from_env_map(&env(&[
            ("SYNAPSE_K8S_WATCH", "1"),
            ("KUBERNETES_SERVICE_HOST", "10.96.0.1"),
        ]))
        .unwrap();
        assert!(k8s_ipv4.k8s_watch);
        assert_eq!(
            k8s_ipv4.k8s_api_url.as_deref(),
            Some("https://10.96.0.1:443")
        );

        let k8s_ipv6 = Config::from_env_map(&env(&[
            ("SYNAPSE_K8S_WATCH", "true"),
            ("KUBERNETES_SERVICE_HOST", "fd00::1"),
            ("KUBERNETES_SERVICE_PORT", "6443"),
            ("SYNAPSE_K8S_NAMESPACE", " * "),
            ("SYNAPSE_K8S_TOKEN_PATH", "/tmp/token"),
            ("SYNAPSE_K8S_CA_PATH", "/tmp/ca.crt"),
            ("SYNAPSE_HARNESSES_PATH", "/etc/synapse/harnesses.toml"),
        ]))
        .unwrap();
        assert_eq!(
            k8s_ipv6.k8s_api_url.as_deref(),
            Some("https://[fd00::1]:6443")
        );
        assert_eq!(k8s_ipv6.k8s_namespace.as_deref(), Some("*"));
        assert_eq!(k8s_ipv6.k8s_token_path, "/tmp/token");
        assert_eq!(k8s_ipv6.k8s_ca_path, "/tmp/ca.crt");
        assert_eq!(k8s_ipv6.harnesses_path, "/etc/synapse/harnesses.toml");

        let k8s_explicit = Config::from_env_map(&env(&[(
            "SYNAPSE_K8S_API_URL",
            "https://k8s.internal:6443/",
        )]))
        .unwrap();
        assert_eq!(
            k8s_explicit.k8s_api_url.as_deref(),
            Some("https://k8s.internal:6443")
        );
        for bad_k8s in [
            "ftp://k8s.internal",
            "https://user:pass@k8s.internal",
            "https://k8s.internal?watch=true",
            "https://k8s.internal#frag",
        ] {
            assert!(
                Config::from_env_map(&env(&[("SYNAPSE_K8S_API_URL", bad_k8s)])).is_err(),
                "expected invalid SYNAPSE_K8S_API_URL '{bad_k8s}'"
            );
        }

        // Shutdown timeout bounds 1..=3600.
        assert_eq!(
            Config::from_env_map(&env(&[("SYNAPSE_SHUTDOWN_TIMEOUT_SECS", "3600")]))
                .unwrap()
                .shutdown_timeout,
            Duration::from_secs(3600)
        );
        assert!(Config::from_env_map(&env(&[("SYNAPSE_SHUTDOWN_TIMEOUT_SECS", "0")])).is_err());
        assert!(Config::from_env_map(&env(&[("SYNAPSE_SHUTDOWN_TIMEOUT_SECS", "3601")])).is_err());
    }

    #[test]
    fn quotas_env_vars_default_parse_and_validate_sync_bounds() {
        use crate::quotas::QuotasMode;

        let defaults = Config::from_env_map(&env(&[])).unwrap();
        assert_eq!(defaults.quotas_path, "config/quotas.toml");
        assert_eq!(defaults.quotas_mode, QuotasMode::Optional);
        assert_eq!(defaults.quota_sync_interval, Duration::from_secs(10));

        let custom = Config::from_env_map(&env(&[
            ("SYNAPSE_QUOTAS_PATH", "/etc/synapse/quotas.toml"),
            ("SYNAPSE_QUOTAS_MODE", " REQUIRED "),
            ("SYNAPSE_QUOTA_SYNC_SECS", "0"),
        ]))
        .unwrap();
        assert_eq!(custom.quotas_path, "/etc/synapse/quotas.toml");
        assert_eq!(custom.quotas_mode, QuotasMode::Required);
        assert_eq!(custom.quota_sync_interval, Duration::ZERO);

        let disabled = Config::from_env_map(&env(&[
            ("SYNAPSE_QUOTAS_MODE", "disabled"),
            ("SYNAPSE_QUOTA_SYNC_SECS", "3600"),
        ]))
        .unwrap();
        assert_eq!(disabled.quotas_mode, QuotasMode::Disabled);
        assert_eq!(disabled.quota_sync_interval, Duration::from_secs(3600));

        assert!(Config::from_env_map(&env(&[("SYNAPSE_QUOTAS_MODE", "bogus")])).is_err());
        assert!(Config::from_env_map(&env(&[("SYNAPSE_QUOTA_SYNC_SECS", "3601")])).is_err());
        assert!(Config::from_env_map(&env(&[("SYNAPSE_QUOTA_SYNC_SECS", "abc")])).is_err());
    }

    #[test]
    fn tasks_mode_defaults_to_disabled() {
        let defaults = Config::from_env_map(&env(&[])).unwrap();
        assert_eq!(defaults.tasks_mode, crate::tasks::TasksMode::Disabled);
        assert_eq!(defaults.tasks_mode.as_str(), "disabled");
        assert_eq!(defaults.tasks_backend, None);
        assert_eq!(defaults.tasks_dsn, None);
    }

    #[test]
    fn unknown_tasks_backend_fails_naming_compiled_set() {
        let err = Config::from_env_map(&env(&[
            ("SYNAPSE_TASKS_MODE", "broker"),
            ("SYNAPSE_TASKS_BACKEND", "mysql"),
        ]))
        .unwrap_err();
        assert!(
            err.to_string().contains("SYNAPSE_TASKS_BACKEND"),
            "unexpected error: {err}"
        );
        // The compiled-in set the message names must track feature flags, not a
        // hardcoded list — assert against whichever set actually applies so
        // this holds in every configuration CI runs, default features included.
        #[cfg(feature = "tasks-sqlite")]
        assert!(
            err.to_string().contains("sqlite"),
            "unexpected error: {err}"
        );
        #[cfg(not(any(feature = "tasks-sqlite", feature = "tasks-postgres")))]
        assert!(err.to_string().contains("none"), "unexpected error: {err}");
    }

    #[test]
    fn broker_mode_without_backend_fails() {
        let err = Config::from_env_map(&env(&[("SYNAPSE_TASKS_MODE", "broker")])).unwrap_err();
        assert!(
            err.to_string().contains("SYNAPSE_TASKS_BACKEND"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn tasks_limits_have_spec_defaults() {
        let defaults = Config::from_env_map(&env(&[])).unwrap().tasks_limits;
        assert_eq!(defaults.lease_ttl, Duration::from_secs(30));
        assert_eq!(defaults.heartbeat_interval, Duration::from_secs(10));
        assert_eq!(defaults.tail_poll_interval, Duration::from_millis(250));
        assert_eq!(defaults.max_events_per_task, 10_000);
        assert_eq!(defaults.event_retention, Duration::from_secs(604_800));
        assert_eq!(defaults.approval_ttl, Duration::from_secs(86_400));
    }

    #[test]
    fn tasks_push_allowlist_defaults_to_empty() {
        let defaults = Config::from_env_map(&env(&[])).unwrap();
        assert_eq!(defaults.tasks_push_allowlist, Vec::<String>::new());

        // An explicitly empty value is the same as unset, not an error.
        let explicit_empty =
            Config::from_env_map(&env(&[("SYNAPSE_TASKS_PUSH_ALLOWLIST", "")])).unwrap();
        assert_eq!(explicit_empty.tasks_push_allowlist, Vec::<String>::new());
    }

    #[test]
    fn tasks_push_allowlist_parses_comma_separated_hosts_lowercased() {
        let cfg = Config::from_env_map(&env(&[(
            "SYNAPSE_TASKS_PUSH_ALLOWLIST",
            "Internal.Example.Corp, 10.0.0.5",
        )]))
        .unwrap();
        assert_eq!(
            cfg.tasks_push_allowlist,
            vec!["internal.example.corp".to_string(), "10.0.0.5".to_string()]
        );
    }

    #[test]
    fn tasks_push_allowlist_rejects_a_blank_entry_from_a_stray_comma() {
        // A malformed/typo'd entry on this security-relaxing setting must
        // fail loudly at boot, not silently drop the entry and leave the
        // allowlist quietly matching less than the operator intended.
        let err = Config::from_env_map(&env(&[(
            "SYNAPSE_TASKS_PUSH_ALLOWLIST",
            "internal.example.corp,,10.0.0.5",
        )]))
        .unwrap_err();
        assert!(
            err.to_string().contains("SYNAPSE_TASKS_PUSH_ALLOWLIST"),
            "unexpected error: {err}"
        );

        let trailing_comma = Config::from_env_map(&env(&[(
            "SYNAPSE_TASKS_PUSH_ALLOWLIST",
            "internal.example.corp,",
        )]))
        .unwrap_err();
        assert!(
            trailing_comma
                .to_string()
                .contains("SYNAPSE_TASKS_PUSH_ALLOWLIST"),
            "unexpected error: {trailing_comma}"
        );
    }

    #[test]
    fn tasks_push_allowlist_rejects_whitespace_inside_an_entry() {
        let err = Config::from_env_map(&env(&[(
            "SYNAPSE_TASKS_PUSH_ALLOWLIST",
            "internal example.corp",
        )]))
        .unwrap_err();
        assert!(
            err.to_string().contains("SYNAPSE_TASKS_PUSH_ALLOWLIST"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn log_format_access_log_sampler_and_otlp_traces_endpoint_parse_and_validate() {
        let def = Config::from_env_map(&env(&[])).unwrap();
        assert_eq!(def.log_format, LogFormat::Text);
        assert_eq!(def.log_format.as_str(), "text");
        assert!(!def.access_log);
        assert_eq!(def.otel_traces_sampler, OtelTracesSampler::AlwaysOn);
        assert_eq!(OtelTracesSampler::default(), OtelTracesSampler::AlwaysOn);
        assert_eq!(def.otlp_traces_endpoint, None);

        // LogFormat variants + fail-fast on unknown value.
        for (raw, want, label) in [
            ("   ", LogFormat::Text, "text"),
            ("text", LogFormat::Text, "text"),
            (" TEXT ", LogFormat::Text, "text"),
            ("json", LogFormat::Json, "json"),
            (" JSON ", LogFormat::Json, "json"),
        ] {
            let c = Config::from_env_map(&env(&[("SYNAPSE_LOG_FORMAT", raw)])).unwrap();
            assert_eq!(c.log_format, want);
            assert_eq!(c.log_format.as_str(), label);
        }
        let fmt_err = Config::from_env_map(&env(&[("SYNAPSE_LOG_FORMAT", "yaml")])).unwrap_err();
        assert!(
            fmt_err
                .to_string()
                .contains("unknown SYNAPSE_LOG_FORMAT 'yaml' (text|json)"),
            "unexpected error: {fmt_err}"
        );

        // SYNAPSE_ACCESS_LOG boolean parsing + fail-fast.
        for val in ["true", "TRUE", "1"] {
            assert!(
                Config::from_env_map(&env(&[("SYNAPSE_ACCESS_LOG", val)]))
                    .unwrap()
                    .access_log
            );
        }
        for val in ["false", "FALSE", "0", "  "] {
            assert!(
                !Config::from_env_map(&env(&[("SYNAPSE_ACCESS_LOG", val)]))
                    .unwrap()
                    .access_log
            );
        }
        let access_err =
            Config::from_env_map(&env(&[("SYNAPSE_ACCESS_LOG", "yes_please")])).unwrap_err();
        assert!(access_err
            .to_string()
            .contains("unknown SYNAPSE_ACCESS_LOG 'yes_please' (true|false)"));

        // OTEL_TRACES_SAMPLER + OTEL_TRACES_SAMPLER_ARG variants & bounds.
        for (pairs, want) in [
            (
                vec![("OTEL_TRACES_SAMPLER", "always_on")],
                OtelTracesSampler::AlwaysOn,
            ),
            (
                vec![("OTEL_TRACES_SAMPLER", " ALWAYS_OFF ")],
                OtelTracesSampler::AlwaysOff,
            ),
            (
                vec![("OTEL_TRACES_SAMPLER", "traceidratio")],
                OtelTracesSampler::TraceIdRatio(1.0),
            ),
            (
                vec![
                    ("OTEL_TRACES_SAMPLER", "traceidratio"),
                    ("OTEL_TRACES_SAMPLER_ARG", "0.25"),
                ],
                OtelTracesSampler::TraceIdRatio(0.25),
            ),
            (
                vec![("OTEL_TRACES_SAMPLER", "parentbased_always_on")],
                OtelTracesSampler::ParentBasedAlwaysOn,
            ),
            (
                vec![("OTEL_TRACES_SAMPLER", "parentbased_always_off")],
                OtelTracesSampler::ParentBasedAlwaysOff,
            ),
            (
                vec![
                    ("OTEL_TRACES_SAMPLER", "parentbased_traceidratio"),
                    ("OTEL_TRACES_SAMPLER_ARG", "0.0"),
                ],
                OtelTracesSampler::ParentBasedTraceIdRatio(0.0),
            ),
        ] {
            let c = Config::from_env_map(&env(&pairs)).unwrap();
            assert_eq!(c.otel_traces_sampler, want, "for {pairs:?}");
        }

        for bad_sampler in [
            vec![("OTEL_TRACES_SAMPLER", "bogus")],
            vec![
                ("OTEL_TRACES_SAMPLER", "traceidratio"),
                ("OTEL_TRACES_SAMPLER_ARG", "1.5"),
            ],
            vec![
                ("OTEL_TRACES_SAMPLER", "parentbased_traceidratio"),
                ("OTEL_TRACES_SAMPLER_ARG", "-0.1"),
            ],
            vec![
                ("OTEL_TRACES_SAMPLER", "traceidratio"),
                ("OTEL_TRACES_SAMPLER_ARG", "NaN"),
            ],
            vec![
                ("OTEL_TRACES_SAMPLER", "traceidratio"),
                ("OTEL_TRACES_SAMPLER_ARG", "not_a_float"),
            ],
        ] {
            assert!(
                Config::from_env_map(&env(&bad_sampler)).is_err(),
                "expected error for {bad_sampler:?}"
            );
        }

        // OTLP endpoint derivation & explicit override precedence.
        let from_base = Config::from_env_map(&env(&[(
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "http://collector.internal:4318/",
        )]))
        .unwrap();
        assert_eq!(
            from_base.otlp_traces_endpoint.as_deref(),
            Some("http://collector.internal:4318/v1/traces")
        );

        let explicit_wins = Config::from_env_map(&env(&[
            (
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "http://collector.internal:4318",
            ),
            (
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                "https://traces.example.com:4318/custom/v1/traces/",
            ),
        ]))
        .unwrap();
        assert_eq!(
            explicit_wins.otlp_traces_endpoint.as_deref(),
            Some("https://traces.example.com:4318/custom/v1/traces")
        );

        for bad_ep in [
            vec![(
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                "grpc://collector:4317",
            )],
            vec![("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "not-a-url")],
            vec![("OTEL_EXPORTER_OTLP_ENDPOINT", "ftp://collector:4318")],
        ] {
            assert!(
                Config::from_env_map(&env(&bad_ep)).is_err(),
                "expected invalid endpoint error for {bad_ep:?}"
            );
        }
    }
}
