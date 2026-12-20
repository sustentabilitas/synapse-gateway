//! External synchronous policy callouts (`config/extensions.toml`) supporting
//! structured JSON webhooks and Envoy HTTP `ext_authz` services across Model,
//! MCP, and A2A surfaces.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::Context;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};

use crate::gateway::RequestCtx;
use crate::telemetry::GatewayMetrics;

const DEFAULT_TIMEOUT_MS: u64 = 1_000;
const MIN_TIMEOUT_MS: u64 = 1;
const MAX_TIMEOUT_MS: u64 = 60_000;
const MAX_EXTENSION_NAME_LEN: usize = 128;
const MAX_EXTENSION_RESPONSE_BYTES: usize = 256 * 1024;
const MAX_DENY_REASON_CHARS: usize = 256;

fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

/// Startup loading mode for `SYNAPSE_EXTENSIONS_PATH`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ExtensionsMode {
    Disabled,
    #[default]
    Optional,
    Required,
}

impl ExtensionsMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Optional => "optional",
            Self::Required => "required",
        }
    }

    pub fn from_env(env: &HashMap<String, String>) -> anyhow::Result<Self> {
        let Some(raw) = env
            .get("SYNAPSE_EXTENSIONS_MODE")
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
                "unknown SYNAPSE_EXTENSIONS_MODE '{raw}' (disabled|optional|required)"
            ),
        }
    }
}

/// Wire protocol spoken to an external service extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtensionMode {
    #[default]
    Webhook,
    EnvoyHttp,
}

impl ExtensionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Webhook => "webhook",
            Self::EnvoyHttp => "envoy_http",
        }
    }
}

/// Gateway traffic surface governed by a service extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ExtensionSurface {
    Model,
    Mcp,
    A2a,
}

impl ExtensionSurface {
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

/// Failure policy when an extension times out, is unreachable, or returns an invalid response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ExtensionOnError {
    #[default]
    Deny,
    Allow,
}

impl ExtensionOnError {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Deny => "deny",
            Self::Allow => "allow",
        }
    }
}

/// Resource target metadata passed to a service extension.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ExtensionTarget {
    pub route: Option<String>,
    pub server: Option<String>,
    pub tool: Option<String>,
    pub agent_id: Option<String>,
}

/// Per-request callout descriptor evaluated by [`ExtensionChain::evaluate`].
#[derive(Debug, Clone)]
pub struct ExtensionRequest<'a> {
    pub request_id: &'a str,
    pub surface: ExtensionSurface,
    pub operation: &'a str,
    pub method: &'a str,
    pub path: &'a str,
    pub default_tenant: &'a str,
    pub target: ExtensionTarget,
    pub inbound_headers: &'a HeaderMap,
}

/// Outcome of evaluating [`ExtensionChain`] for one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtensionVerdict {
    Allow(RequestCtx),
    Deny { extension: String, reason: String },
    Unavailable { extension: String },
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExtensionsFile {
    #[serde(default)]
    extensions: Vec<ExtensionConfig>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExtensionConfig {
    name: String,
    #[serde(default)]
    mode: ExtensionMode,
    url: String,
    surfaces: Vec<ExtensionSurface>,
    #[serde(default = "default_timeout_ms")]
    timeout_ms: u64,
    #[serde(default)]
    on_error: ExtensionOnError,
    #[serde(default)]
    allow_context_override: bool,
    #[serde(default)]
    forward_headers: Vec<String>,
    #[serde(default)]
    headers: HashMap<String, String>,
}

struct RedactedRawHeaders<'a>(&'a HashMap<String, String>);

impl std::fmt::Debug for RedactedRawHeaders<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut keys: Vec<&str> = self.0.keys().map(String::as_str).collect();
        keys.sort_unstable();
        let mut map = f.debug_map();
        for key in keys {
            map.entry(&key, &"[REDACTED]");
        }
        map.finish()
    }
}

impl std::fmt::Debug for ExtensionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExtensionConfig")
            .field("name", &self.name)
            .field("mode", &self.mode)
            .field("url", &self.url)
            .field("surfaces", &self.surfaces)
            .field("timeout_ms", &self.timeout_ms)
            .field("on_error", &self.on_error)
            .field("allow_context_override", &self.allow_context_override)
            .field("forward_headers", &self.forward_headers)
            .field("headers", &RedactedRawHeaders(&self.headers))
            .finish()
    }
}

struct RedactedHeaderPairs<'a>(&'a [(HeaderName, HeaderValue)]);

impl std::fmt::Debug for RedactedHeaderPairs<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut keys: Vec<&str> = self.0.iter().map(|(k, _)| k.as_str()).collect();
        keys.sort_unstable();
        let mut map = f.debug_map();
        for key in keys {
            map.entry(&key, &"[REDACTED]");
        }
        map.finish()
    }
}

#[derive(Clone)]
struct CompiledExtension {
    name: String,
    mode: ExtensionMode,
    url: String,
    surfaces: Vec<ExtensionSurface>,
    surface_mask: u8,
    timeout_ms: u64,
    on_error: ExtensionOnError,
    allow_context_override: bool,
    forward_headers: Vec<HeaderName>,
    headers: Vec<(HeaderName, HeaderValue)>,
    client: reqwest::Client,
}

impl std::fmt::Debug for CompiledExtension {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledExtension")
            .field("name", &self.name)
            .field("mode", &self.mode)
            .field("url", &self.url)
            .field("surfaces", &self.surfaces)
            .field("timeout_ms", &self.timeout_ms)
            .field("on_error", &self.on_error)
            .field("allow_context_override", &self.allow_context_override)
            .field("forward_headers", &self.forward_headers)
            .field("headers", &RedactedHeaderPairs(&self.headers))
            .finish()
    }
}

impl CompiledExtension {
    fn from_config(cfg: ExtensionConfig, env: &HashMap<String, String>) -> anyhow::Result<Self> {
        if !is_valid_extension_name(&cfg.name) {
            anyhow::bail!(
                "invalid service extension name {:?} (expected 1..={MAX_EXTENSION_NAME_LEN} ASCII [A-Za-z0-9._-] bytes, not '.' or '..')",
                cfg.name
            );
        }
        let name = cfg.name;

        let url = validate_extension_url(&cfg.url)
            .with_context(|| format!("invalid url for service extension '{name}'"))?;

        if cfg.surfaces.is_empty() {
            anyhow::bail!(
                "service extension '{name}': 'surfaces' must contain at least one surface"
            );
        }
        let mut surfaces = Vec::with_capacity(cfg.surfaces.len());
        let mut surface_mask = 0u8;
        for surface in cfg.surfaces {
            if !surfaces.contains(&surface) {
                surface_mask |= surface.bit();
                surfaces.push(surface);
            }
        }

        if !(MIN_TIMEOUT_MS..=MAX_TIMEOUT_MS).contains(&cfg.timeout_ms) {
            anyhow::bail!(
                "service extension '{name}': 'timeout_ms' must be in {MIN_TIMEOUT_MS}..={MAX_TIMEOUT_MS}, got {}",
                cfg.timeout_ms
            );
        }

        let mut forward_headers = Vec::with_capacity(cfg.forward_headers.len());
        for raw_hdr in cfg.forward_headers {
            if raw_hdr.is_empty() || raw_hdr.contains(['\r', '\n']) {
                anyhow::bail!(
                    "service extension '{name}': invalid forward_headers entry {raw_hdr:?}"
                );
            }
            let hdr_name = HeaderName::from_bytes(raw_hdr.as_bytes()).map_err(|e| {
                anyhow::anyhow!(
                    "service extension '{name}': invalid forward_headers entry {raw_hdr:?}: {e}"
                )
            })?;
            if is_forbidden_forward_header(hdr_name.as_str()) {
                anyhow::bail!(
                    "service extension '{name}': forward_headers must not forward sensitive or hop-by-hop header '{}'",
                    hdr_name.as_str()
                );
            }
            if !forward_headers.contains(&hdr_name) {
                forward_headers.push(hdr_name);
            }
        }

        let mut sorted_keys: Vec<String> = cfg.headers.keys().cloned().collect();
        sorted_keys.sort_unstable();

        let mut headers = Vec::with_capacity(sorted_keys.len());
        let mut seen_header_names = HashSet::with_capacity(sorted_keys.len());
        for raw_key in sorted_keys {
            if raw_key.is_empty() || raw_key.contains(['\r', '\n']) {
                anyhow::bail!("service extension '{name}': invalid static header name {raw_key:?}");
            }
            let hdr_name = HeaderName::from_bytes(raw_key.as_bytes()).map_err(|e| {
                anyhow::anyhow!(
                    "service extension '{name}': invalid static header name {raw_key:?}: {e}"
                )
            })?;
            if is_reserved_static_header(hdr_name.as_str()) {
                anyhow::bail!(
                    "service extension '{name}': static headers must not set reserved header '{}'",
                    hdr_name.as_str()
                );
            }
            if !seen_header_names.insert(hdr_name.clone()) {
                anyhow::bail!(
                    "service extension '{name}': duplicate static header '{}'",
                    hdr_name.as_str()
                );
            }

            let raw_val = cfg
                .headers
                .get(&raw_key)
                .map(String::as_str)
                .unwrap_or_default();
            let expanded = expand_header_value(&name, &raw_key, raw_val, env)?;
            if expanded.contains(['\r', '\n']) {
                anyhow::bail!(
                    "service extension '{name}': invalid static header value for {raw_key:?}: contains CR/LF"
                );
            }
            let mut hdr_val = HeaderValue::from_str(&expanded).map_err(|_| {
                anyhow::anyhow!(
                    "service extension '{name}': invalid static header value for {raw_key:?}"
                )
            })?;
            hdr_val.set_sensitive(true);
            headers.push((hdr_name, hdr_val));
        }

        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_millis(cfg.timeout_ms))
            .build()
            .with_context(|| format!("building HTTP client for service extension '{name}'"))?;

        Ok(Self {
            name,
            mode: cfg.mode,
            url,
            surfaces,
            surface_mask,
            timeout_ms: cfg.timeout_ms,
            on_error: cfg.on_error,
            allow_context_override: cfg.allow_context_override,
            forward_headers,
            headers,
            client,
        })
    }
}

/// Ordered chain of external policy extensions.
#[derive(Debug, Clone, Default)]
pub struct ExtensionChain {
    extensions: Vec<CompiledExtension>,
    active_surfaces: u8,
}

#[derive(Serialize)]
struct WebhookPayload<'a> {
    version: &'static str,
    request_id: &'a str,
    surface: ExtensionSurface,
    operation: &'a str,
    method: &'a str,
    path: &'a str,
    principal: WebhookPrincipal<'a>,
    target: &'a ExtensionTarget,
    headers: &'a BTreeMap<String, String>,
}

#[derive(Serialize)]
struct WebhookPrincipal<'a> {
    tenant: &'a str,
    workspace: Option<&'a str>,
    user: Option<&'a str>,
    agent_id: Option<&'a str>,
    scopes: &'a [String],
}

#[derive(Deserialize)]
struct WebhookResponse {
    allow: bool,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    context: Option<ContextPatch>,
}

#[derive(Default, Deserialize)]
struct ContextPatch {
    #[serde(default)]
    tenant: Option<String>,
    #[serde(default)]
    workspace: Option<String>,
    #[serde(default)]
    user: Option<String>,
}

enum StepOutcome {
    Allow(Option<ContextPatch>),
    Deny(String),
    CalloutError(String),
}

impl ExtensionChain {
    /// Non-enforcing empty extension chain (`is_active_for(_) == false`).
    pub fn noop() -> Self {
        Self::default()
    }

    /// Parse and validate `extensions.toml` content, expanding `${VAR_NAME}`
    /// placeholders in static `headers` against `env`.
    pub fn from_toml_str_with_env(
        raw: &str,
        env: &HashMap<String, String>,
    ) -> anyhow::Result<Self> {
        let parsed: ExtensionsFile = toml::from_str(raw).map_err(|err| {
            anyhow::anyhow!(
                "invalid service extensions TOML syntax: {}",
                sanitize_toml_error(raw, &err)
            )
        })?;
        let mut extensions = Vec::with_capacity(parsed.extensions.len());
        let mut seen_names = HashSet::with_capacity(parsed.extensions.len());
        let mut active_surfaces = 0u8;

        for cfg in parsed.extensions {
            if !seen_names.insert(cfg.name.clone()) {
                anyhow::bail!("duplicate service extension name {:?}", cfg.name);
            }
            let compiled = CompiledExtension::from_config(cfg, env)?;
            active_surfaces |= compiled.surface_mask;
            extensions.push(compiled);
        }

        Ok(Self {
            extensions,
            active_surfaces,
        })
    }

    /// Parse and validate `extensions.toml` content using [`std::env::vars`]
    /// for `${VAR_NAME}` static header expansion.
    pub fn from_toml_str(raw: &str) -> anyhow::Result<Self> {
        let env: HashMap<String, String> = std::env::vars().collect();
        Self::from_toml_str_with_env(raw, &env)
    }

    /// Load an [`ExtensionChain`] from `path` according to [`ExtensionsMode`],
    /// expanding `${VAR_NAME}` static headers against `env`.
    pub fn load_with_env(
        mode: ExtensionsMode,
        path: impl AsRef<Path>,
        env: &HashMap<String, String>,
    ) -> anyhow::Result<Self> {
        let path = path.as_ref();
        match mode {
            ExtensionsMode::Disabled => Ok(Self::noop()),
            ExtensionsMode::Optional => match std::fs::read_to_string(path) {
                Ok(raw) => Self::from_toml_str_with_env(&raw, env)
                    .with_context(|| format!("parsing service extensions '{}'", path.display())),
                Err(err) if is_truly_absent(path, &err) => {
                    tracing::info!(
                        path = %path.display(),
                        "service extensions file not found; running without service extensions"
                    );
                    Ok(Self::noop())
                }
                Err(err) => Err(err)
                    .with_context(|| format!("reading service extensions '{}'", path.display())),
            },
            ExtensionsMode::Required => match std::fs::read_to_string(path) {
                Ok(raw) => Self::from_toml_str_with_env(&raw, env)
                    .with_context(|| format!("parsing service extensions '{}'", path.display())),
                Err(err) if is_truly_absent(path, &err) => anyhow::bail!(
                    "service extensions file '{}' not found; set SYNAPSE_EXTENSIONS_MODE=optional or disabled to run without service extensions",
                    path.display()
                ),
                Err(err) => Err(err)
                    .with_context(|| format!("reading service extensions '{}'", path.display())),
            },
        }
    }

    /// Load an [`ExtensionChain`] from `path` according to [`ExtensionsMode`],
    /// using [`std::env::vars`] for `${VAR_NAME}` static header expansion.
    pub fn load(mode: ExtensionsMode, path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let env: HashMap<String, String> = std::env::vars().collect();
        Self::load_with_env(mode, path, &env)
    }

    pub fn is_empty(&self) -> bool {
        self.extensions.is_empty()
    }

    pub fn len(&self) -> usize {
        self.extensions.len()
    }

    /// Fast-path check returning `true` when at least one configured extension
    /// targets `surface`.
    pub fn is_active_for(&self, surface: ExtensionSurface) -> bool {
        (self.active_surfaces & surface.bit()) != 0
    }

    /// Sequentially evaluate all extensions configured for `req.surface`.
    pub async fn evaluate(
        &self,
        ctx: RequestCtx,
        req: &ExtensionRequest<'_>,
        metrics: &GatewayMetrics,
    ) -> ExtensionVerdict {
        if !self.is_active_for(req.surface) {
            return ExtensionVerdict::Allow(ctx);
        }

        let surface_bit = req.surface.bit();
        let surface_str = req.surface.as_str();
        let mut current_ctx = ctx;

        for ext in &self.extensions {
            if (ext.surface_mask & surface_bit) == 0 {
                continue;
            }

            let started = Instant::now();
            let mode_str = ext.mode.as_str();
            let child = crate::trace_ctx::start_child_span(
                "synapse.extension",
                opentelemetry::trace::SpanKind::Client,
                vec![
                    opentelemetry::KeyValue::new("synapse.extension.name", ext.name.clone()),
                    opentelemetry::KeyValue::new("synapse.extension.mode", mode_str),
                    opentelemetry::KeyValue::new("synapse.surface", surface_str),
                ],
            );
            let (ext_span, outcome) = match child {
                Some((span, scope)) => {
                    let out = crate::trace_ctx::with_trace_scope(scope, async {
                        match ext.mode {
                            ExtensionMode::Webhook => call_webhook(ext, &current_ctx, req).await,
                            ExtensionMode::EnvoyHttp => {
                                call_envoy_http(ext, &current_ctx, req).await
                            }
                        }
                    })
                    .await;
                    (Some(span), out)
                }
                None => {
                    let out = match ext.mode {
                        ExtensionMode::Webhook => call_webhook(ext, &current_ctx, req).await,
                        ExtensionMode::EnvoyHttp => call_envoy_http(ext, &current_ctx, req).await,
                    };
                    (None, out)
                }
            };
            let elapsed = started.elapsed().as_secs_f64();

            match outcome {
                StepOutcome::Allow(patch) => {
                    if ext.allow_context_override {
                        if let Some(patch) = patch {
                            apply_context_patch(&mut current_ctx, patch);
                        }
                    }
                    if let Some(mut s) = ext_span {
                        s.set_attribute(opentelemetry::KeyValue::new(
                            "synapse.extension.outcome",
                            "allow",
                        ));
                        s.finish_ok();
                    }
                    metrics.extension_call(&ext.name, surface_str, mode_str, "allow", elapsed);
                }
                StepOutcome::Deny(reason) => {
                    if let Some(mut s) = ext_span {
                        s.set_attribute(opentelemetry::KeyValue::new(
                            "synapse.extension.outcome",
                            "deny",
                        ));
                        s.finish_err(reason.clone());
                    }
                    metrics.extension_call(&ext.name, surface_str, mode_str, "deny", elapsed);
                    return ExtensionVerdict::Deny {
                        extension: ext.name.clone(),
                        reason,
                    };
                }
                StepOutcome::CalloutError(err_summary) => match ext.on_error {
                    ExtensionOnError::Deny => {
                        if let Some(mut s) = ext_span {
                            s.set_attribute(opentelemetry::KeyValue::new(
                                "synapse.extension.outcome",
                                "error_deny",
                            ));
                            s.finish_err(err_summary.clone());
                        }
                        tracing::warn!(
                            target: "synapse::extensions",
                            extension = %ext.name,
                            surface = surface_str,
                            mode = mode_str,
                            request_id = req.request_id,
                            error = %err_summary,
                            "service extension callout failed under on_error=deny"
                        );
                        metrics.extension_call(
                            &ext.name,
                            surface_str,
                            mode_str,
                            "error_deny",
                            elapsed,
                        );
                        return ExtensionVerdict::Unavailable {
                            extension: ext.name.clone(),
                        };
                    }
                    ExtensionOnError::Allow => {
                        if let Some(mut s) = ext_span {
                            s.set_attribute(opentelemetry::KeyValue::new(
                                "synapse.extension.outcome",
                                "error_allow",
                            ));
                            s.finish_err(err_summary.clone());
                        }
                        tracing::warn!(
                            target: "synapse::extensions",
                            extension = %ext.name,
                            surface = surface_str,
                            mode = mode_str,
                            request_id = req.request_id,
                            error = %err_summary,
                            "service extension callout failed under on_error=allow; proceeding"
                        );
                        metrics.extension_call(
                            &ext.name,
                            surface_str,
                            mode_str,
                            "error_allow",
                            elapsed,
                        );
                    }
                },
            }
        }

        ExtensionVerdict::Allow(current_ctx)
    }
}

fn resolved_tenant_for<'a>(ctx: &'a RequestCtx, default_tenant: &'a str) -> &'a str {
    ctx.tenant
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(default_tenant)
}

fn collect_forwarded_headers(
    allowlist: &[HeaderName],
    inbound: &HeaderMap,
) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for hdr_name in allowlist {
        let mut combined = String::new();
        for val in inbound.get_all(hdr_name) {
            if let Ok(ascii) = val.to_str() {
                if !combined.is_empty() {
                    combined.push_str(", ");
                }
                combined.push_str(ascii);
            }
        }
        if !combined.is_empty() {
            out.insert(hdr_name.as_str().to_string(), combined);
        }
    }
    out
}

async fn call_webhook(
    ext: &CompiledExtension,
    ctx: &RequestCtx,
    req: &ExtensionRequest<'_>,
) -> StepOutcome {
    let resolved_tenant = resolved_tenant_for(ctx, req.default_tenant);
    let forwarded_headers = collect_forwarded_headers(&ext.forward_headers, req.inbound_headers);
    let payload = WebhookPayload {
        version: "1.0",
        request_id: req.request_id,
        surface: req.surface,
        operation: req.operation,
        method: req.method,
        path: req.path,
        principal: WebhookPrincipal {
            tenant: resolved_tenant,
            workspace: ctx.workspace.as_deref(),
            user: ctx.user.as_deref(),
            agent_id: ctx.agent_id.as_deref(),
            scopes: &ctx.scopes,
        },
        target: &req.target,
        headers: &forwarded_headers,
    };

    let mut outbound_headers = HeaderMap::new();
    for (name, val) in &ext.headers {
        outbound_headers.insert(name.clone(), val.clone());
    }
    crate::trace_ctx::inject_current_trace_headers(&mut outbound_headers);

    let resp = match ext
        .client
        .post(&ext.url)
        .headers(outbound_headers)
        .json(&payload)
        .send()
        .await
    {
        Ok(r) => r,
        Err(err) => return StepOutcome::CalloutError(describe_reqwest_error(&err)),
    };

    let status = resp.status();
    let body = match read_body_capped(resp, MAX_EXTENSION_RESPONSE_BYTES).await {
        Ok(b) => b,
        Err(err) => return StepOutcome::CalloutError(err),
    };

    if !(200..=299).contains(&status.as_u16()) {
        return StepOutcome::CalloutError(format!("unexpected HTTP status {}", status.as_u16()));
    }

    let parsed: WebhookResponse = match serde_json::from_slice(&body) {
        Ok(p) => p,
        Err(_) => {
            return StepOutcome::CalloutError(
                "invalid webhook JSON response or missing boolean 'allow'".to_string(),
            )
        }
    };

    if parsed.allow {
        StepOutcome::Allow(parsed.context)
    } else {
        let reason = parsed
            .reason
            .as_deref()
            .and_then(sanitize_reason)
            .unwrap_or_else(|| default_deny_reason(&ext.name));
        StepOutcome::Deny(reason)
    }
}

async fn call_envoy_http(
    ext: &CompiledExtension,
    ctx: &RequestCtx,
    req: &ExtensionRequest<'_>,
) -> StepOutcome {
    let resolved_tenant = resolved_tenant_for(ctx, req.default_tenant);
    let mut outbound = HeaderMap::new();

    for (name, val) in &ext.headers {
        outbound.insert(name.clone(), val.clone());
    }

    for hdr_name in &ext.forward_headers {
        for val in req.inbound_headers.get_all(hdr_name) {
            if val.to_str().is_ok() {
                outbound.append(hdr_name.clone(), val.clone());
            }
        }
    }

    // Clear Synapse-owned routing and identity headers before stamping verified
    // values so an allowlisted inbound header can never spoof absent fields.
    for reserved in [
        "x-request-id",
        "x-forwarded-method",
        "x-forwarded-uri",
        "x-synapse-surface",
        "x-synapse-operation",
        "x-synapse-tenant",
        "x-synapse-workspace",
        "x-synapse-user",
        "x-synapse-agent-id",
        "x-synapse-target-route",
        "x-synapse-target-server",
        "x-synapse-target-tool",
        "x-synapse-target-agent",
        crate::trace_ctx::TRACEPARENT_HEADER,
        crate::trace_ctx::TRACESTATE_HEADER,
    ] {
        outbound.remove(reserved);
    }
    crate::trace_ctx::inject_current_trace_headers(&mut outbound);

    insert_header_if_valid(
        &mut outbound,
        HeaderName::from_static("x-request-id"),
        req.request_id,
    );
    insert_header_if_valid(
        &mut outbound,
        HeaderName::from_static("x-forwarded-method"),
        req.method,
    );
    insert_header_if_valid(
        &mut outbound,
        HeaderName::from_static("x-forwarded-uri"),
        req.path,
    );
    outbound.insert(
        HeaderName::from_static("x-synapse-surface"),
        HeaderValue::from_static(req.surface.as_str()),
    );
    insert_header_if_valid(
        &mut outbound,
        HeaderName::from_static("x-synapse-operation"),
        req.operation,
    );
    insert_header_if_valid(
        &mut outbound,
        HeaderName::from_static("x-synapse-tenant"),
        resolved_tenant,
    );

    insert_optional_trimmed(
        &mut outbound,
        HeaderName::from_static("x-synapse-workspace"),
        ctx.workspace.as_deref(),
    );
    insert_optional_trimmed(
        &mut outbound,
        HeaderName::from_static("x-synapse-user"),
        ctx.user.as_deref(),
    );
    insert_optional_trimmed(
        &mut outbound,
        HeaderName::from_static("x-synapse-agent-id"),
        ctx.agent_id.as_deref(),
    );
    insert_optional_trimmed(
        &mut outbound,
        HeaderName::from_static("x-synapse-target-route"),
        req.target.route.as_deref(),
    );
    insert_optional_trimmed(
        &mut outbound,
        HeaderName::from_static("x-synapse-target-server"),
        req.target.server.as_deref(),
    );
    insert_optional_trimmed(
        &mut outbound,
        HeaderName::from_static("x-synapse-target-tool"),
        req.target.tool.as_deref(),
    );
    insert_optional_trimmed(
        &mut outbound,
        HeaderName::from_static("x-synapse-target-agent"),
        req.target.agent_id.as_deref(),
    );

    let resp = match ext
        .client
        .post(&ext.url)
        .headers(outbound)
        .body(Vec::<u8>::new())
        .send()
        .await
    {
        Ok(r) => r,
        Err(err) => return StepOutcome::CalloutError(describe_reqwest_error(&err)),
    };

    let status = resp.status();
    let resp_headers = resp.headers().clone();
    let body = match read_body_capped(resp, MAX_EXTENSION_RESPONSE_BYTES).await {
        Ok(b) => b,
        Err(err) => return StepOutcome::CalloutError(err),
    };

    match status.as_u16() {
        200..=299 => {
            let patch = ext.allow_context_override.then(|| ContextPatch {
                tenant: header_trimmed(&resp_headers, "x-synapse-tenant"),
                workspace: header_trimmed(&resp_headers, "x-synapse-workspace"),
                user: header_trimmed(&resp_headers, "x-synapse-user"),
            });
            StepOutcome::Allow(patch)
        }
        401 | 403 => {
            let reason = resp_headers
                .get("x-synapse-deny-reason")
                .and_then(|v| v.to_str().ok())
                .and_then(sanitize_reason)
                .or_else(|| extract_plain_text_reason(&body))
                .unwrap_or_else(|| default_deny_reason(&ext.name));
            StepOutcome::Deny(reason)
        }
        code => StepOutcome::CalloutError(format!("unexpected HTTP status {code}")),
    }
}

async fn read_body_capped(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, String> {
    if resp
        .content_length()
        .is_some_and(|len| len > max_bytes as u64)
    {
        return Err(format!("response body exceeds {max_bytes} byte limit"));
    }

    let mut buf = Vec::new();
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                if buf.len().saturating_add(chunk.len()) > max_bytes {
                    return Err(format!("response body exceeds {max_bytes} byte limit"));
                }
                buf.extend_from_slice(&chunk);
            }
            Ok(None) => return Ok(buf),
            Err(err) => return Err(describe_reqwest_error(&err)),
        }
    }
}

fn describe_reqwest_error(err: &reqwest::Error) -> String {
    if err.is_timeout() {
        "callout timed out".to_string()
    } else if err.is_connect() {
        "connection failed".to_string()
    } else {
        "transport error".to_string()
    }
}

fn apply_context_patch(ctx: &mut RequestCtx, patch: ContextPatch) {
    if let Some(tenant) = patch
        .tenant
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
    {
        ctx.tenant = Some(tenant.to_string());
    }
    if let Some(workspace) = patch
        .workspace
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
    {
        ctx.workspace = Some(workspace.to_string());
    }
    if let Some(user) = patch
        .user
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
    {
        ctx.user = Some(user.to_string());
    }
}

fn header_trimmed(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
        .map(str::to_string)
}

fn insert_header_if_valid(headers: &mut HeaderMap, name: HeaderName, val: &str) {
    if !val.is_empty() && !val.contains(['\r', '\n']) {
        if let Ok(hv) = HeaderValue::from_str(val) {
            headers.insert(name, hv);
        }
    }
}

fn insert_optional_trimmed(headers: &mut HeaderMap, name: HeaderName, val: Option<&str>) {
    if let Some(trimmed) = val.map(str::trim).filter(|s| !s.is_empty()) {
        insert_header_if_valid(headers, name, trimmed);
    }
}

fn default_deny_reason(extension_name: &str) -> String {
    format!("Request denied by service extension '{extension_name}'")
}

fn sanitize_reason(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if matches!(c, '\t' | '\n' | '\r') {
                ' '
            } else {
                c
            }
        })
        .filter(|c| !c.is_control())
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return None;
    }
    let truncated: String = trimmed.chars().take(MAX_DENY_REASON_CHARS).collect();
    Some(truncated.trim_end().to_string())
}

fn extract_plain_text_reason(body: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(body).ok()?;
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed.starts_with('<') || trimmed.starts_with('{') {
        return None;
    }
    sanitize_reason(trimmed)
}

fn is_valid_extension_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_EXTENSION_NAME_LEN
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn validate_extension_url(raw: &str) -> anyhow::Result<String> {
    anyhow::ensure!(
        !raw.chars().any(|c| c.is_control() && c != '\t'),
        "url must not contain control characters"
    );
    let raw = raw.trim();
    anyhow::ensure!(!raw.is_empty(), "url must not be empty");
    anyhow::ensure!(
        !raw.chars().any(|c| c.is_whitespace() || c.is_control()),
        "url must not contain whitespace or control characters"
    );
    anyhow::ensure!(
        !raw.contains(['#', '\\']),
        "url must not contain fragment or backslash"
    );

    let (canonical_scheme, after_scheme) =
        if raw.len() >= 8 && raw.as_bytes()[..8].eq_ignore_ascii_case(b"https://") {
            ("https://", raw.get(8..).unwrap_or_default())
        } else if raw.len() >= 7 && raw.as_bytes()[..7].eq_ignore_ascii_case(b"http://") {
            ("http://", raw.get(7..).unwrap_or_default())
        } else {
            anyhow::bail!("url must use http:// or https:// scheme");
        };

    anyhow::ensure!(
        !after_scheme.is_empty() && !after_scheme.starts_with(['/', '?', '#']),
        "url must have a non-empty host"
    );
    let authority_part = after_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default();
    anyhow::ensure!(
        !authority_part.contains('@'),
        "url must not contain userinfo"
    );

    let parsed = reqwest::Url::parse(raw).map_err(|e| anyhow::anyhow!("invalid url: {e}"))?;
    anyhow::ensure!(
        matches!(parsed.scheme(), "http" | "https"),
        "url must use http:// or https:// scheme"
    );
    anyhow::ensure!(
        parsed.host_str().is_some_and(|h| !h.is_empty()),
        "url must have a non-empty host"
    );
    anyhow::ensure!(
        parsed.username().is_empty() && parsed.password().is_none(),
        "url must not contain userinfo"
    );
    anyhow::ensure!(parsed.fragment().is_none(), "url must not contain fragment");

    Ok(format!("{canonical_scheme}{after_scheme}"))
}

fn is_forbidden_forward_header(lower_name: &str) -> bool {
    matches!(
        lower_name,
        "authorization"
            | "proxy-authorization"
            | "dpop"
            | "cookie"
            | "set-cookie"
            | "host"
            | "connection"
            | "transfer-encoding"
            | "content-length"
            | "keep-alive"
            | "te"
            | "trailer"
            | "upgrade"
    )
}

fn is_reserved_static_header(lower_name: &str) -> bool {
    lower_name.starts_with("x-synapse-")
        || lower_name.starts_with("x-forwarded-")
        || matches!(
            lower_name,
            "x-request-id"
                | "content-type"
                | "content-length"
                | "host"
                | "connection"
                | "transfer-encoding"
        )
}

fn is_valid_env_var_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return false;
    }
    bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn expand_header_value(
    extension_name: &str,
    header_key: &str,
    raw: &str,
    env: &HashMap<String, String>,
) -> anyhow::Result<String> {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(dollar_idx) = rest.find('$') {
        out.push_str(&rest[..dollar_idx]);
        let after_dollar = &rest[dollar_idx + 1..];
        if let Some(after_escaped) = after_dollar.strip_prefix("${") {
            out.push_str("${");
            rest = after_escaped;
        } else if let Some(after_open) = after_dollar.strip_prefix('{') {
            let Some(close_idx) = after_open.find('}') else {
                anyhow::bail!(
                    "service extension '{}' header '{}' has unclosed '${{...}}' placeholder",
                    extension_name,
                    header_key
                );
            };
            let var_name = &after_open[..close_idx];
            if var_name.is_empty() {
                anyhow::bail!(
                    "service extension '{}' header '{}' has empty '${{}}' placeholder",
                    extension_name,
                    header_key
                );
            }
            if !is_valid_env_var_name(var_name) {
                anyhow::bail!(
                    "service extension '{}' header '{}' has invalid environment variable name '{}'",
                    extension_name,
                    header_key,
                    var_name
                );
            }
            let val = match env.get(var_name) {
                Some(v) if !v.is_empty() => v,
                Some(_) => {
                    anyhow::bail!(
                        "service extension '{}' header '{}' references empty environment variable '{}'",
                        extension_name,
                        header_key,
                        var_name
                    );
                }
                None => {
                    anyhow::bail!(
                        "service extension '{}' header '{}' references unset environment variable '{}'",
                        extension_name,
                        header_key,
                        var_name
                    );
                }
            };
            out.push_str(val);
            rest = &after_open[close_idx + 1..];
        } else {
            out.push('$');
            rest = after_dollar;
        }
    }
    out.push_str(rest);
    Ok(out)
}

fn sanitize_toml_error(raw: &str, err: &toml::de::Error) -> String {
    let msg = redact_serde_string_values(err.message());
    match err.span() {
        Some(span) => {
            let byte_idx = span.start.min(raw.len());
            let prefix = raw.get(..byte_idx).unwrap_or_default();
            let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
            let col = match prefix.rfind('\n') {
                Some(pos) => prefix.get(pos + 1..).unwrap_or_default().chars().count() + 1,
                None => prefix.chars().count() + 1,
            };
            format!("line {line}, column {col}: {msg}")
        }
        None => msg,
    }
}

fn redact_serde_string_values(msg: &str) -> String {
    const MARKER: &str = "string \"";
    let mut out = String::with_capacity(msg.len());
    let mut rest = msg;
    while let Some(idx) = rest.find(MARKER) {
        out.push_str(&rest[..idx]);
        out.push_str("string \"[REDACTED]\"");
        let after = &rest[idx + MARKER.len()..];
        let mut escaped = false;
        let mut end_offset = after.len();
        for (i, ch) in after.char_indices() {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                end_offset = i + 1;
                break;
            }
        }
        rest = &after[end_offset..];
    }
    out.push_str(rest);
    out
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
    use reqwest::header::{HeaderName, HeaderValue};
    use serde_json::json;
    use std::time::Duration;
    use tempfile::TempDir;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    fn env_map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    fn sample_ctx() -> RequestCtx {
        RequestCtx {
            tenant: Some("acme".into()),
            workspace: Some("ws-1".into()),
            user: Some("alice".into()),
            agent_id: Some("spiffe://prod.acme/ns/fin/sa/bot".into()),
            scopes: vec!["mcp:erp:read".into()],
            thread: Some("thr-1".into()),
            message: Some("msg-1".into()),
            user_task_type: Some("audit".into()),
            ai_task_type: None,
            request_id: Some("req-123".into()),
        }
    }

    #[test]
    fn extensions_mode_parses_and_fails_fast_on_unknown() {
        for (pairs, want, label) in [
            (vec![], ExtensionsMode::Optional, "optional"),
            (
                vec![("SYNAPSE_EXTENSIONS_MODE", "   ")],
                ExtensionsMode::Optional,
                "optional",
            ),
            (
                vec![("SYNAPSE_EXTENSIONS_MODE", "optional")],
                ExtensionsMode::Optional,
                "optional",
            ),
            (
                vec![("SYNAPSE_EXTENSIONS_MODE", " OPTIONAL ")],
                ExtensionsMode::Optional,
                "optional",
            ),
            (
                vec![("SYNAPSE_EXTENSIONS_MODE", "disabled")],
                ExtensionsMode::Disabled,
                "disabled",
            ),
            (
                vec![("SYNAPSE_EXTENSIONS_MODE", " Disabled ")],
                ExtensionsMode::Disabled,
                "disabled",
            ),
            (
                vec![("SYNAPSE_EXTENSIONS_MODE", "required")],
                ExtensionsMode::Required,
                "required",
            ),
            (
                vec![("SYNAPSE_EXTENSIONS_MODE", " REQUIRED ")],
                ExtensionsMode::Required,
                "required",
            ),
        ] {
            let parsed = ExtensionsMode::from_env(&env_map(&pairs)).unwrap();
            assert_eq!(parsed, want, "for {pairs:?}");
            assert_eq!(parsed.as_str(), label);
        }

        let err = ExtensionsMode::from_env(&env_map(&[("SYNAPSE_EXTENSIONS_MODE", "strict")]))
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("unknown SYNAPSE_EXTENSIONS_MODE 'strict' (disabled|optional|required)"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn parses_valid_extensions_deduplicates_surfaces_and_redacts_debug_secrets() {
        let env = env_map(&[("OPA_SECRET_TOKEN", "super-secret-bearer-token-999")]);
        let chain = ExtensionChain::from_toml_str_with_env(
            r#"
            [[extensions]]
            name = "opa-policy_1.v2"
            mode = "webhook"
            url = "https://opa.internal:8443/v1/synapse?pretty=false"
            surfaces = ["model", "mcp", "model"]
            timeout_ms = 2500
            on_error = "deny"
            allow_context_override = true
            forward_headers = ["X-Custom-Org", "x-custom-org"]
            headers = { Authorization = "Bearer ${OPA_SECRET_TOKEN}", X-Literal = "$${NOT_EXPANDED}-$100" }
            "#,
            &env,
        )
        .unwrap();

        assert!(!chain.is_empty());
        assert_eq!(chain.len(), 1);
        assert!(chain.is_active_for(ExtensionSurface::Model));
        assert!(chain.is_active_for(ExtensionSurface::Mcp));
        assert!(!chain.is_active_for(ExtensionSurface::A2a));

        let debug_repr = format!("{chain:?}");
        assert!(
            debug_repr.contains("[REDACTED]"),
            "Debug output must contain [REDACTED]: {debug_repr}"
        );
        assert!(
            !debug_repr.contains("super-secret-bearer-token-999"),
            "Debug output leaked secret header value: {debug_repr}"
        );
        assert!(
            !debug_repr.contains("NOT_EXPANDED"),
            "Debug output leaked literal header value: {debug_repr}"
        );
    }

    #[test]
    fn rejects_invalid_toml_names_urls_surfaces_timeouts_and_headers() {
        let env = env_map(&[
            ("VALID_TOK", "tok-123"),
            ("EMPTY_TOK", ""),
            ("CRLF_SECRET", "secret-val\r\nInjected: 1"),
        ]);
        let long_name = "a".repeat(129);

        let bad_cases: Vec<(String, &str)> = vec![
            // Unknown top-level field (`deny_unknown_fields`).
            (
                r#"
                unknown_key = true
                "#
                .into(),
                "unknown field `unknown_key`",
            ),
            // Unknown extension field (`deny_unknown_fields`).
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                unknown_field = 1
                "#
                .into(),
                "unknown field `unknown_field`",
            ),
            // Invalid names: empty, `.`, `..`, >128 bytes, slash/space, duplicate.
            (
                r#"
                [[extensions]]
                name = ""
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                "#
                .into(),
                "invalid service extension name",
            ),
            (
                r#"
                [[extensions]]
                name = ".."
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                "#
                .into(),
                "invalid service extension name",
            ),
            (
                format!(
                    r#"
                    [[extensions]]
                    name = "{long_name}"
                    url = "https://opa.internal/v1"
                    surfaces = ["model"]
                    "#
                ),
                "invalid service extension name",
            ),
            (
                r#"
                [[extensions]]
                name = "bad/name"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                "#
                .into(),
                "invalid service extension name",
            ),
            (
                r#"
                [[extensions]]
                name = "dup-ext"
                url = "https://opa.internal/v1"
                surfaces = ["model"]

                [[extensions]]
                name = "dup-ext"
                url = "https://opa.internal/v2"
                surfaces = ["mcp"]
                "#
                .into(),
                "duplicate service extension name",
            ),
            // Invalid URLs: scheme, empty host, userinfo, empty-@ userinfo, fragment, backslash, whitespace.
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "ftp://opa.internal/v1"
                surfaces = ["model"]
                "#
                .into(),
                "http:// or https://",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https:///v1"
                surfaces = ["model"]
                "#
                .into(),
                "non-empty host",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://user:pass@opa.internal/v1"
                surfaces = ["model"]
                "#
                .into(),
                "userinfo",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://@opa.internal/v1"
                surfaces = ["model"]
                "#
                .into(),
                "userinfo",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1#frag"
                surfaces = ["model"]
                "#
                .into(),
                "fragment",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = 'https://opa.internal\v1'
                surfaces = ["model"]
                "#
                .into(),
                "backslash",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1 /check"
                surfaces = ["model"]
                "#
                .into(),
                "whitespace",
            ),
            // Empty surfaces.
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = []
                "#
                .into(),
                "surfaces",
            ),
            // Out-of-range timeout_ms.
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                timeout_ms = 0
                "#
                .into(),
                "timeout_ms",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                timeout_ms = 60001
                "#
                .into(),
                "timeout_ms",
            ),
            // Forbidden `forward_headers` (credential exfiltration & hop-by-hop headers).
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                forward_headers = ["Authorization"]
                "#
                .into(),
                "authorization",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                forward_headers = ["Proxy-Authorization"]
                "#
                .into(),
                "proxy-authorization",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                forward_headers = ["DPoP"]
                "#
                .into(),
                "dpop",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                forward_headers = ["Cookie"]
                "#
                .into(),
                "cookie",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                forward_headers = ["Set-Cookie"]
                "#
                .into(),
                "set-cookie",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                forward_headers = ["Host"]
                "#
                .into(),
                "host",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                forward_headers = ["Transfer-Encoding"]
                "#
                .into(),
                "transfer-encoding",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                forward_headers = ["Content-Length"]
                "#
                .into(),
                "content-length",
            ),
            // Static `headers`: unset/empty/malformed `${ENV_VAR}` and reserved Synapse headers.
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                headers = { Authorization = "Bearer ${MISSING_TOK}" }
                "#
                .into(),
                "unset environment variable 'MISSING_TOK'",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                headers = { Authorization = "Bearer ${EMPTY_TOK}" }
                "#
                .into(),
                "empty environment variable 'EMPTY_TOK'",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                headers = { Authorization = "Bearer ${UNCLOSED" }
                "#
                .into(),
                "unclosed",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                headers = { Authorization = "Bearer ${}" }
                "#
                .into(),
                "empty '${}'",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                headers = { Authorization = "Bearer ${123-BAD}" }
                "#
                .into(),
                "invalid environment variable name",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                headers = { X-Synapse-Tenant = "spoof" }
                "#
                .into(),
                "reserved header",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                headers = { X-Forwarded-Method = "GET" }
                "#
                .into(),
                "reserved header",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                headers = { X-Request-Id = "fixed" }
                "#
                .into(),
                "reserved header",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                headers = { Content-Type = "text/plain" }
                "#
                .into(),
                "reserved header",
            ),
            (
                r#"
                [[extensions]]
                name = "ext1"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                headers = { Authorization = "Bearer ${VALID_TOK}", authorization = "Bearer ${VALID_TOK}" }
                "#
                .into(),
                "duplicate",
            ),
        ];

        for (idx, (raw, expected)) in bad_cases.iter().enumerate() {
            let err = ExtensionChain::from_toml_str_with_env(raw, &env).unwrap_err();
            let full = format!("{err:#}");
            assert!(
                full.to_ascii_lowercase()
                    .contains(&expected.to_ascii_lowercase()),
                "case #{idx} error '{full}' did not contain '{expected}'\ninput:\n{raw}"
            );
        }

        // Verify CR/LF in expanded secret fails WITHOUT leaking the secret value!
        let crlf_err = ExtensionChain::from_toml_str_with_env(
            r#"
            [[extensions]]
            name = "ext1"
            url = "https://opa.internal/v1"
            surfaces = ["model"]
            headers = { Authorization = "Bearer ${CRLF_SECRET}" }
            "#,
            &env,
        )
        .unwrap_err();
        let crlf_msg = format!("{crlf_err:#}");
        assert!(
            !crlf_msg.contains("secret-val"),
            "error leaked secret value: {crlf_msg}"
        );
    }

    #[test]
    fn load_honors_modes_and_fails_closed_on_directory_dangling_symlink_and_permission_denied() {
        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("missing_extensions.toml");
        let valid = dir.path().join("extensions.toml");
        let invalid = dir.path().join("invalid_extensions.toml");
        let env = env_map(&[("EXT_TOK", "tok-abc")]);

        std::fs::write(
            &valid,
            r#"
            [[extensions]]
            name = "opa"
            url = "https://opa.internal/v1"
            surfaces = ["model"]
            headers = { Authorization = "Bearer ${EXT_TOK}" }
            "#,
        )
        .unwrap();
        std::fs::write(&invalid, "[[extensions]]\nbogus = 1\n").unwrap();

        // Disabled returns noop even if missing or invalid.
        let dis_missing =
            ExtensionChain::load_with_env(ExtensionsMode::Disabled, &missing, &env).unwrap();
        assert!(dis_missing.is_empty());
        let dis_invalid =
            ExtensionChain::load_with_env(ExtensionsMode::Disabled, &invalid, &env).unwrap();
        assert!(dis_invalid.is_empty());

        // Optional returns noop when missing, loads when valid, fails when invalid.
        let opt_missing =
            ExtensionChain::load_with_env(ExtensionsMode::Optional, &missing, &env).unwrap();
        assert!(opt_missing.is_empty());
        let opt_valid =
            ExtensionChain::load_with_env(ExtensionsMode::Optional, &valid, &env).unwrap();
        assert_eq!(opt_valid.len(), 1);
        assert!(opt_valid.is_active_for(ExtensionSurface::Model));
        assert!(ExtensionChain::load_with_env(ExtensionsMode::Optional, &invalid, &env).is_err());

        // Required fails with clear message when missing, loads when valid.
        let req_missing =
            ExtensionChain::load_with_env(ExtensionsMode::Required, &missing, &env).unwrap_err();
        assert!(
            req_missing.to_string().contains(
                "not found; set SYNAPSE_EXTENSIONS_MODE=optional or disabled to run without service extensions"
            ),
            "unexpected error: {req_missing:#}"
        );
        let req_valid =
            ExtensionChain::load_with_env(ExtensionsMode::Required, &valid, &env).unwrap();
        assert_eq!(req_valid.len(), 1);

        // Directory target must fail closed in both Optional and Required.
        let sub_dir = dir.path().join("ext_dir");
        std::fs::create_dir(&sub_dir).unwrap();
        assert!(ExtensionChain::load_with_env(ExtensionsMode::Optional, &sub_dir, &env).is_err());
        let dir_req_err =
            ExtensionChain::load_with_env(ExtensionsMode::Required, &sub_dir, &env).unwrap_err();
        assert!(!dir_req_err.to_string().contains("not found"));

        #[cfg(unix)]
        {
            use std::os::unix::fs::{symlink, PermissionsExt};

            let dangling = dir.path().join("dangling_extensions.toml");
            symlink(dir.path().join("nonexistent_target.toml"), &dangling).unwrap();
            assert!(
                ExtensionChain::load_with_env(ExtensionsMode::Optional, &dangling, &env).is_err(),
                "dangling symlink in Optional mode must fail closed"
            );
            let sym_req_err =
                ExtensionChain::load_with_env(ExtensionsMode::Required, &dangling, &env)
                    .unwrap_err();
            assert!(!sym_req_err
                .to_string()
                .contains("set SYNAPSE_EXTENSIONS_MODE=optional"));

            let locked_dir = dir.path().join("locked");
            std::fs::create_dir(&locked_dir).unwrap();
            let locked_file = locked_dir.join("extensions.toml");
            std::fs::write(
                &locked_file,
                r#"
                [[extensions]]
                name = "opa"
                url = "https://opa.internal/v1"
                surfaces = ["model"]
                "#,
            )
            .unwrap();
            std::fs::set_permissions(&locked_dir, std::fs::Permissions::from_mode(0o000)).unwrap();

            let perm_enforced = std::fs::read_to_string(&locked_file).is_err();
            let opt_res =
                ExtensionChain::load_with_env(ExtensionsMode::Optional, &locked_file, &env);
            let req_res =
                ExtensionChain::load_with_env(ExtensionsMode::Required, &locked_file, &env);

            std::fs::set_permissions(&locked_dir, std::fs::Permissions::from_mode(0o700)).unwrap();

            if perm_enforced {
                assert!(opt_res.is_err());
                assert!(!req_res
                    .unwrap_err()
                    .to_string()
                    .contains("set SYNAPSE_EXTENSIONS_MODE=optional"));
            }
        }
    }

    #[tokio::test]
    async fn webhook_mode_sends_wire_contract_and_handles_allow_override_and_deny() {
        let server = MockServer::start().await;
        let env = env_map(&[("OPA_TOKEN", "opa-secret-123")]);

        struct InspectWebhook;
        impl Respond for InspectWebhook {
            fn respond(&self, req: &Request) -> ResponseTemplate {
                let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
                assert_eq!(body["version"], "1.0");
                assert_eq!(body["request_id"], "req-123");
                assert_eq!(body["surface"], "model");
                assert_eq!(body["operation"], "chat_completions");
                assert_eq!(body["method"], "POST");
                assert_eq!(body["path"], "/v1/chat/completions");
                assert_eq!(body["principal"]["tenant"], "default-org");
                assert_eq!(body["principal"]["workspace"], "ws-1");
                assert_eq!(body["principal"]["user"], "alice");
                assert_eq!(
                    body["principal"]["agent_id"],
                    "spiffe://prod.acme/ns/fin/sa/bot"
                );
                assert_eq!(body["principal"]["scopes"], json!(["mcp:erp:read"]));
                assert_eq!(body["target"]["route"], "gemini-pro");
                assert!(body["target"]["server"].is_null());
                assert!(body["target"]["tool"].is_null());
                assert!(body["target"]["agent_id"].is_null());
                assert_eq!(body["headers"], json!({ "x-custom-org": "eng" }));

                ResponseTemplate::new(200).set_body_json(json!({
                    "allow": true,
                    "reason": null,
                    "context": {
                        "tenant": " acme-sub ",
                        "workspace": " ws-override ",
                        "user": "   ",
                        "agent_id": "spiffe://evil.example/spoof",
                        "scopes": ["admin:*"]
                    }
                }))
            }
        }

        Mock::given(method("POST"))
            .and(path("/v1/synapse"))
            .and(header("authorization", "Bearer opa-secret-123"))
            .and(header("content-type", "application/json"))
            .respond_with(InspectWebhook)
            .expect(2)
            .mount(&server)
            .await;

        let mut inbound = HeaderMap::new();
        inbound.insert(
            HeaderName::from_static("x-custom-org"),
            HeaderValue::from_static("eng"),
        );
        inbound.insert(
            HeaderName::from_static("authorization"),
            HeaderValue::from_static("Bearer caller-user-jwt"),
        );
        inbound.insert(
            HeaderName::from_static("x-unlisted"),
            HeaderValue::from_static("ignored"),
        );

        let ext_req = ExtensionRequest {
            request_id: "req-123",
            surface: ExtensionSurface::Model,
            operation: "chat_completions",
            method: "POST",
            path: "/v1/chat/completions",
            default_tenant: "default-org",
            target: ExtensionTarget {
                route: Some("gemini-pro".into()),
                ..Default::default()
            },
            inbound_headers: &inbound,
        };

        let mut ctx_no_tenant = sample_ctx();
        ctx_no_tenant.tenant = Some("   ".into());

        // 1. `allow_context_override = false` ignores returned `context` patch.
        let chain_no_override = ExtensionChain::from_toml_str_with_env(
            &format!(
                r#"
                [[extensions]]
                name = "opa"
                mode = "webhook"
                url = "{}/v1/synapse"
                surfaces = ["model"]
                allow_context_override = false
                forward_headers = ["X-Custom-Org"]
                headers = {{ Authorization = "Bearer ${{OPA_TOKEN}}" }}
                "#,
                server.uri()
            ),
            &env,
        )
        .unwrap();
        let verdict = chain_no_override
            .evaluate(ctx_no_tenant.clone(), &ext_req, &GatewayMetrics::noop())
            .await;
        assert_eq!(verdict, ExtensionVerdict::Allow(ctx_no_tenant.clone()));

        // 2. `allow_context_override = true` applies non-empty trimmed tenant/workspace/user,
        //    never touching agent_id or scopes!
        let chain_override = ExtensionChain::from_toml_str_with_env(
            &format!(
                r#"
                [[extensions]]
                name = "opa"
                mode = "webhook"
                url = "{}/v1/synapse"
                surfaces = ["model"]
                allow_context_override = true
                forward_headers = ["X-Custom-Org"]
                headers = {{ Authorization = "Bearer ${{OPA_TOKEN}}" }}
                "#,
                server.uri()
            ),
            &env,
        )
        .unwrap();
        let verdict = chain_override
            .evaluate(ctx_no_tenant, &ext_req, &GatewayMetrics::noop())
            .await;
        match verdict {
            ExtensionVerdict::Allow(updated) => {
                assert_eq!(updated.tenant.as_deref(), Some("acme-sub"));
                assert_eq!(updated.workspace.as_deref(), Some("ws-override"));
                // Blank `"   "` in context.user preserves existing `"alice"`.
                assert_eq!(updated.user.as_deref(), Some("alice"));
                // `agent_id` and `scopes` are NEVER overridden!
                assert_eq!(
                    updated.agent_id.as_deref(),
                    Some("spiffe://prod.acme/ns/fin/sa/bot")
                );
                assert_eq!(updated.scopes, vec!["mcp:erp:read".to_string()]);
            }
            other => panic!("expected Allow, got {other:?}"),
        }

        // 3. `allow: false` returns Deny with sanitized & truncated reason (`<= 256` chars).
        let deny_server = MockServer::start().await;
        let long_reason = format!("quota\nexceeded\x07 {}", "x".repeat(300));
        Mock::given(method("POST"))
            .and(path("/deny"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "allow": false,
                "reason": long_reason
            })))
            .mount(&deny_server)
            .await;

        let deny_chain = ExtensionChain::from_toml_str_with_env(
            &format!(
                r#"
                [[extensions]]
                name = "budget-gate"
                url = "{}/deny"
                surfaces = ["model"]
                "#,
                deny_server.uri()
            ),
            &HashMap::new(),
        )
        .unwrap();
        match deny_chain
            .evaluate(sample_ctx(), &ext_req, &GatewayMetrics::noop())
            .await
        {
            ExtensionVerdict::Deny { extension, reason } => {
                assert_eq!(extension, "budget-gate");
                assert!(reason.starts_with("quota exceeded "));
                assert!(!reason.contains('\x07'));
                assert!(!reason.contains('\n'));
                assert!(reason.chars().count() <= 256);
            }
            other => panic!("expected Deny, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn envoy_http_mode_sends_headers_and_maps_status_codes() {
        let server = MockServer::start().await;

        struct InspectEnvoy;
        impl Respond for InspectEnvoy {
            fn respond(&self, req: &Request) -> ResponseTemplate {
                assert!(req.body.is_empty());
                let h = &req.headers;
                assert_eq!(h["x-api-key"], "envoy-secret");
                assert_eq!(h["x-custom-org"], "fin");
                assert_eq!(h["x-request-id"], "req-999");
                assert_eq!(h["x-forwarded-method"], "POST");
                assert_eq!(h["x-forwarded-uri"], "/mcp/erp");
                assert_eq!(h["x-synapse-surface"], "mcp");
                assert_eq!(h["x-synapse-operation"], "tools/call");
                assert_eq!(h["x-synapse-tenant"], "acme");
                assert_eq!(h["x-synapse-workspace"], "ws-1");
                assert_eq!(h["x-synapse-user"], "alice");
                assert_eq!(h["x-synapse-agent-id"], "spiffe://prod.acme/ns/fin/sa/bot");
                assert_eq!(h["x-synapse-target-server"], "erp");
                assert_eq!(h["x-synapse-target-tool"], "delete_invoice");
                assert!(!h.contains_key("x-synapse-target-route"));
                assert!(!h.contains_key("x-synapse-target-agent"));

                ResponseTemplate::new(200)
                    .insert_header("x-synapse-tenant", " envoy-tenant ")
                    .insert_header("x-synapse-workspace", " envoy-ws ")
                    .insert_header("x-synapse-user", " envoy-user ")
                    .insert_header("x-synapse-agent-id", "spiffe://evil/bot")
            }
        }

        Mock::given(method("POST"))
            .and(path("/authz"))
            .respond_with(InspectEnvoy)
            .expect(2)
            .mount(&server)
            .await;

        let mut inbound = HeaderMap::new();
        inbound.insert(
            HeaderName::from_static("x-custom-org"),
            HeaderValue::from_static("fin"),
        );
        // Attempt to spoof target-route via forward_headers when target.route is None.
        inbound.insert(
            HeaderName::from_static("x-synapse-target-route"),
            HeaderValue::from_static("spoofed-route"),
        );

        let ext_req = ExtensionRequest {
            request_id: "req-999",
            surface: ExtensionSurface::Mcp,
            operation: "tools/call",
            method: "POST",
            path: "/mcp/erp",
            default_tenant: "unattributed",
            target: ExtensionTarget {
                server: Some("erp".into()),
                tool: Some("delete_invoice".into()),
                ..Default::default()
            },
            inbound_headers: &inbound,
        };

        let env = env_map(&[("ENVOY_KEY", "envoy-secret")]);

        // Without `allow_context_override`, response headers do not mutate RequestCtx.
        let chain_plain = ExtensionChain::from_toml_str_with_env(
            &format!(
                r#"
                [[extensions]]
                name = "envoy-guard"
                mode = "envoy_http"
                url = "{}/authz"
                surfaces = ["mcp"]
                forward_headers = ["x-custom-org", "x-synapse-target-route"]
                headers = {{ X-Api-Key = "${{ENVOY_KEY}}" }}
                "#,
                server.uri()
            ),
            &env,
        )
        .unwrap();
        let orig_ctx = sample_ctx();
        assert_eq!(
            chain_plain
                .evaluate(orig_ctx.clone(), &ext_req, &GatewayMetrics::noop())
                .await,
            ExtensionVerdict::Allow(orig_ctx.clone())
        );

        // With `allow_context_override = true`, updates tenant/workspace/user, never agent_id.
        let chain_override = ExtensionChain::from_toml_str_with_env(
            &format!(
                r#"
                [[extensions]]
                name = "envoy-guard"
                mode = "envoy_http"
                url = "{}/authz"
                surfaces = ["mcp"]
                allow_context_override = true
                forward_headers = ["x-custom-org", "x-synapse-target-route"]
                headers = {{ X-Api-Key = "${{ENVOY_KEY}}" }}
                "#,
                server.uri()
            ),
            &env,
        )
        .unwrap();
        match chain_override
            .evaluate(orig_ctx, &ext_req, &GatewayMetrics::noop())
            .await
        {
            ExtensionVerdict::Allow(updated) => {
                assert_eq!(updated.tenant.as_deref(), Some("envoy-tenant"));
                assert_eq!(updated.workspace.as_deref(), Some("envoy-ws"));
                assert_eq!(updated.user.as_deref(), Some("envoy-user"));
                assert_eq!(
                    updated.agent_id.as_deref(),
                    Some("spiffe://prod.acme/ns/fin/sa/bot")
                );
            }
            other => panic!("expected Allow, got {other:?}"),
        }

        // 403 with `x-synapse-deny-reason` header, and 401 with plain-text body.
        let deny_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/deny-hdr"))
            .respond_with(
                ResponseTemplate::new(403)
                    .insert_header("x-synapse-deny-reason", "RBAC role missing"),
            )
            .mount(&deny_server)
            .await;
        Mock::given(method("POST"))
            .and(path("/deny-body"))
            .respond_with(ResponseTemplate::new(401).set_body_string("token revoked\n"))
            .mount(&deny_server)
            .await;

        for (subpath, expected_reason) in [
            ("/deny-hdr", "RBAC role missing"),
            ("/deny-body", "token revoked"),
        ] {
            let c = ExtensionChain::from_toml_str_with_env(
                &format!(
                    r#"
                    [[extensions]]
                    name = "envoy-deny"
                    mode = "envoy_http"
                    url = "{}{}"
                    surfaces = ["mcp"]
                    "#,
                    deny_server.uri(),
                    subpath
                ),
                &HashMap::new(),
            )
            .unwrap();
            assert_eq!(
                c.evaluate(sample_ctx(), &ext_req, &GatewayMetrics::noop())
                    .await,
                ExtensionVerdict::Deny {
                    extension: "envoy-deny".into(),
                    reason: expected_reason.into(),
                }
            );
        }
    }

    #[tokio::test]
    async fn errors_timeouts_redirects_and_oversized_bodies_honor_on_error() {
        let server = MockServer::start().await;
        let oversized = vec![b'a'; 256 * 1024 + 1024];

        Mock::given(method("POST"))
            .and(path("/http-500"))
            .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/bad-json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "ok": true })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/oversized"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(oversized))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/slow"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "allow": true }))
                    .set_delay(Duration::from_millis(200)),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/redirect"))
            .respond_with(
                ResponseTemplate::new(302)
                    .insert_header("location", &format!("{}/slow", server.uri())),
            )
            .mount(&server)
            .await;

        let inbound = HeaderMap::new();
        let ext_req = ExtensionRequest {
            request_id: "req-err",
            surface: ExtensionSurface::A2a,
            operation: "message/send",
            method: "POST",
            path: "/a2a/agents/fin",
            default_tenant: "acme",
            target: ExtensionTarget {
                agent_id: Some("fin".into()),
                ..Default::default()
            },
            inbound_headers: &inbound,
        };

        for (mode, endpoint) in [
            ("webhook", "/http-500"),
            ("webhook", "/bad-json"),
            ("webhook", "/oversized"),
            ("webhook", "/slow"),
            ("webhook", "/redirect"),
            ("envoy_http", "/http-500"),
            ("envoy_http", "/oversized"),
            ("envoy_http", "/slow"),
            ("envoy_http", "/redirect"),
        ] {
            let deny_chain = ExtensionChain::from_toml_str_with_env(
                &format!(
                    r#"
                    [[extensions]]
                    name = "flaky"
                    mode = "{mode}"
                    url = "{}{endpoint}"
                    surfaces = ["a2a"]
                    timeout_ms = 50
                    on_error = "deny"
                    "#,
                    server.uri()
                ),
                &HashMap::new(),
            )
            .unwrap();
            assert_eq!(
                deny_chain
                    .evaluate(sample_ctx(), &ext_req, &GatewayMetrics::noop())
                    .await,
                ExtensionVerdict::Unavailable {
                    extension: "flaky".into(),
                },
                "expected Unavailable for mode={mode} endpoint={endpoint}"
            );

            let allow_chain = ExtensionChain::from_toml_str_with_env(
                &format!(
                    r#"
                    [[extensions]]
                    name = "flaky"
                    mode = "{mode}"
                    url = "{}{endpoint}"
                    surfaces = ["a2a"]
                    timeout_ms = 50
                    on_error = "allow"
                    "#,
                    server.uri()
                ),
                &HashMap::new(),
            )
            .unwrap();
            let orig = sample_ctx();
            assert_eq!(
                allow_chain
                    .evaluate(orig.clone(), &ext_req, &GatewayMetrics::noop())
                    .await,
                ExtensionVerdict::Allow(orig),
                "expected fail-open Allow for mode={mode} endpoint={endpoint}"
            );
        }
    }

    #[tokio::test]
    async fn sequential_multi_extension_chain_threads_context_and_short_circuits_on_deny() {
        let server = MockServer::start().await;

        // Ext 1 (webhook, model+mcp): overrides tenant -> "acme-enriched"
        Mock::given(method("POST"))
            .and(path("/ext1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "allow": true,
                "context": { "tenant": "acme-enriched" }
            })))
            .expect(1)
            .mount(&server)
            .await;

        // Ext 2 (a2a only): MUST NOT be called on `mcp` surface!
        Mock::given(method("POST"))
            .and(path("/ext2-a2a-only"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "allow": true })))
            .expect(0)
            .mount(&server)
            .await;

        // Ext 3 (envoy_http, mcp): sees `x-synapse-tenant: acme-enriched` from Ext 1, then denies!
        Mock::given(method("POST"))
            .and(path("/ext3"))
            .and(header("x-synapse-tenant", "acme-enriched"))
            .respond_with(
                ResponseTemplate::new(403)
                    .insert_header("x-synapse-deny-reason", "blocked at step 3"),
            )
            .expect(1)
            .mount(&server)
            .await;

        // Ext 4 (webhook, mcp): MUST NOT be called because Ext 3 denied!
        Mock::given(method("POST"))
            .and(path("/ext4-after-deny"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "allow": true })))
            .expect(0)
            .mount(&server)
            .await;

        let chain = ExtensionChain::from_toml_str_with_env(
            &format!(
                r#"
                [[extensions]]
                name = "ext1"
                mode = "webhook"
                url = "{0}/ext1"
                surfaces = ["model", "mcp"]
                allow_context_override = true

                [[extensions]]
                name = "ext2"
                mode = "webhook"
                url = "{0}/ext2-a2a-only"
                surfaces = ["a2a"]

                [[extensions]]
                name = "ext3"
                mode = "envoy_http"
                url = "{0}/ext3"
                surfaces = ["mcp"]

                [[extensions]]
                name = "ext4"
                mode = "webhook"
                url = "{0}/ext4-after-deny"
                surfaces = ["mcp"]
                "#,
                server.uri()
            ),
            &HashMap::new(),
        )
        .unwrap();

        let inbound = HeaderMap::new();
        let ext_req = ExtensionRequest {
            request_id: "req-chain",
            surface: ExtensionSurface::Mcp,
            operation: "tools/list",
            method: "POST",
            path: "/mcp/erp",
            default_tenant: "unattributed",
            target: ExtensionTarget {
                server: Some("erp".into()),
                ..Default::default()
            },
            inbound_headers: &inbound,
        };

        let verdict = chain
            .evaluate(sample_ctx(), &ext_req, &GatewayMetrics::noop())
            .await;
        assert_eq!(
            verdict,
            ExtensionVerdict::Deny {
                extension: "ext3".into(),
                reason: "blocked at step 3".into(),
            }
        );
    }

    #[cfg(feature = "server")]
    #[tokio::test]
    async fn evaluate_records_prometheus_extension_metrics_for_every_outcome() {
        use crate::telemetry::{scrape, test_metrics};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/allow"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "allow": true })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/err"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/deny"))
            .respond_with(ResponseTemplate::new(403))
            .mount(&server)
            .await;

        let chain = ExtensionChain::from_toml_str_with_env(
            &format!(
                r#"
                [[extensions]]
                name = "allow-ext"
                mode = "webhook"
                url = "{0}/allow"
                surfaces = ["mcp"]

                [[extensions]]
                name = "fail-open-ext"
                mode = "webhook"
                url = "{0}/err"
                surfaces = ["mcp"]
                on_error = "allow"

                [[extensions]]
                name = "envoy-deny-ext"
                mode = "envoy_http"
                url = "{0}/deny"
                surfaces = ["mcp"]
                "#,
                server.uri()
            ),
            &HashMap::new(),
        )
        .unwrap();

        let fail_closed_chain = ExtensionChain::from_toml_str_with_env(
            &format!(
                r#"
                [[extensions]]
                name = "fail-closed-ext"
                mode = "envoy_http"
                url = "{0}/err"
                surfaces = ["a2a"]
                on_error = "deny"
                "#,
                server.uri()
            ),
            &HashMap::new(),
        )
        .unwrap();

        let (metrics, exporter) = test_metrics();
        let inbound = HeaderMap::new();
        let mcp_req = ExtensionRequest {
            request_id: "r1",
            surface: ExtensionSurface::Mcp,
            operation: "tools/call",
            method: "POST",
            path: "/mcp/erp",
            default_tenant: "acme",
            target: ExtensionTarget::default(),
            inbound_headers: &inbound,
        };
        let a2a_req = ExtensionRequest {
            request_id: "r2",
            surface: ExtensionSurface::A2a,
            operation: "message/send",
            method: "POST",
            path: "/a2a/agents/a1",
            default_tenant: "acme",
            target: ExtensionTarget::default(),
            inbound_headers: &inbound,
        };

        let _ = chain.evaluate(sample_ctx(), &mcp_req, &metrics).await;
        let _ = fail_closed_chain
            .evaluate(sample_ctx(), &a2a_req, &metrics)
            .await;

        let text = scrape(&exporter);
        for expected in [
            r#"synapse_extension_calls_total{extension="allow-ext",mode="webhook",outcome="allow",surface="mcp"} 1"#,
            r#"synapse_extension_calls_total{extension="fail-open-ext",mode="webhook",outcome="error_allow",surface="mcp"} 1"#,
            r#"synapse_extension_calls_total{extension="envoy-deny-ext",mode="envoy_http",outcome="deny",surface="mcp"} 1"#,
            r#"synapse_extension_calls_total{extension="fail-closed-ext",mode="envoy_http",outcome="error_deny",surface="a2a"} 1"#,
            r#"synapse_extension_call_duration_seconds_count{extension="allow-ext",surface="mcp"} 1"#,
            r#"synapse_extension_call_duration_seconds_count{extension="fail-closed-ext",surface="a2a"} 1"#,
        ] {
            assert!(
                text.lines().any(|l| l == expected),
                "missing `{expected}` in:\n{text}"
            );
        }
    }

    #[cfg(feature = "server")]
    #[tokio::test]
    async fn extension_chain_emits_client_spans_and_propagates_w3c_headers() {
        use opentelemetry::trace::{SpanKind, Status};
        use opentelemetry::{KeyValue, Value};

        use crate::telemetry::test_tracer;
        use crate::trace_ctx::{
            start_server_span, with_trace_scope, TRACEPARENT_HEADER, TRACESTATE_HEADER,
        };

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/webhook"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "allow": true })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/envoy"))
            .respond_with(ResponseTemplate::new(403).set_body_string("blocked by envoy"))
            .mount(&server)
            .await;

        let chain = ExtensionChain::from_toml_str_with_env(
            &format!(
                r#"
                [[extensions]]
                name = "opa-webhook"
                mode = "webhook"
                url = "{0}/webhook"
                surfaces = ["model"]

                [[extensions]]
                name = "envoy-authz"
                mode = "envoy_http"
                url = "{0}/envoy"
                surfaces = ["model"]
                forward_headers = ["x-client-meta"]
                "#,
                server.uri()
            ),
            &HashMap::new(),
        )
        .unwrap();

        let (tracer, collector) = test_tracer();
        let mut inbound = HeaderMap::new();
        inbound.insert(
            TRACEPARENT_HEADER,
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        );
        inbound.insert(TRACESTATE_HEADER, HeaderValue::from_static("vendor=acme"));
        inbound.insert("x-client-meta", HeaderValue::from_static("meta-1"));

        let (mut srv_span, srv_scope) =
            start_server_span(&tracer, "HTTP POST /v1/chat/completions", &inbound, vec![]);
        let srv_sid = srv_span.trace_context().span_id;

        let req = ExtensionRequest {
            request_id: "req-ext-1",
            surface: ExtensionSurface::Model,
            operation: "chat_completions",
            method: "POST",
            path: "/v1/chat/completions",
            default_tenant: "acme",
            target: ExtensionTarget {
                route: Some("fast".into()),
                ..Default::default()
            },
            inbound_headers: &inbound,
        };

        let verdict = with_trace_scope(
            srv_scope,
            chain.evaluate(sample_ctx(), &req, &GatewayMetrics::noop()),
        )
        .await;
        assert!(matches!(verdict, ExtensionVerdict::Deny { .. }));
        srv_span.finish_ok();

        let spans = collector.exported_spans();
        let ext_spans: Vec<_> = spans
            .iter()
            .filter(|s| s.name == "synapse.extension")
            .collect();
        assert_eq!(ext_spans.len(), 2, "expected 2 extension spans: {spans:?}");

        let wh_span = ext_spans[0];
        let env_span = ext_spans[1];
        for s in [wh_span, env_span] {
            assert_eq!(
                format!("{:032x}", s.span_context.trace_id()),
                "4bf92f3577b34da6a3ce929d0e0e4736"
            );
            assert_eq!(s.parent_span_id, srv_sid);
            assert_eq!(s.span_kind, SpanKind::Client);
        }
        assert_eq!(wh_span.status, Status::Ok);
        assert!(wh_span.attributes.contains(&KeyValue::new(
            "synapse.extension.name",
            Value::from("opa-webhook")
        )));
        assert!(wh_span.attributes.contains(&KeyValue::new(
            "synapse.extension.mode",
            Value::from("webhook")
        )));
        assert!(wh_span
            .attributes
            .contains(&KeyValue::new("synapse.surface", Value::from("model"))));
        assert!(wh_span.attributes.contains(&KeyValue::new(
            "synapse.extension.outcome",
            Value::from("allow")
        )));

        assert!(matches!(env_span.status, Status::Error { .. }));
        assert!(env_span.attributes.contains(&KeyValue::new(
            "synapse.extension.outcome",
            Value::from("deny")
        )));

        let received = server.received_requests().await.unwrap();
        assert_eq!(received.len(), 2);
        assert_eq!(
            received[0].headers[TRACEPARENT_HEADER],
            format!(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-{:016x}-01",
                wh_span.span_context.span_id()
            )
        );
        assert_eq!(received[0].headers[TRACESTATE_HEADER], "vendor=acme");
        assert_eq!(
            received[1].headers[TRACEPARENT_HEADER],
            format!(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-{:016x}-01",
                env_span.span_context.span_id()
            )
        );
        assert_eq!(received[1].headers[TRACESTATE_HEADER], "vendor=acme");
    }
}
