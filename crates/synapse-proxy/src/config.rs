//! Proxy config: listeners, context sources, observability, and routes with transform steps.

use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use url::Url;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    #[serde(default = "default_addr")]
    pub addr: String,
    #[serde(default = "default_admin_addr")]
    pub admin_addr: String,
    #[serde(default = "default_metrics_addr")]
    pub metrics_addr: String,
    #[serde(default)]
    pub log_format: ProxyLogFormat,
    #[serde(default)]
    pub access_log: bool,
    #[serde(default)]
    pub otlp_endpoint: Option<String>,
    #[serde(default)]
    pub otlp_traces_endpoint: Option<String>,
    #[serde(default = "default_otel_service_name")]
    pub otel_service_name: String,
    #[serde(skip, default)]
    pub otel_traces_sampler: ProxyOtelTracesSampler,
    #[serde(default)]
    pub context: ContextConfig,
    #[serde(default)]
    pub identity: IdentityConfig,
    #[serde(default)]
    pub routes: Vec<Route>,
}

fn default_addr() -> String {
    "0.0.0.0:8787".into()
}
fn default_admin_addr() -> String {
    "127.0.0.1:8788".into()
}
fn default_metrics_addr() -> String {
    "0.0.0.0:9090".into()
}
fn default_otel_service_name() -> String {
    "synapse-proxy".into()
}
fn default_spiffe_refresh_secs() -> u64 {
    30
}
fn default_subject_token_type() -> String {
    "urn:ietf:params:oauth:token-type:access_token".into()
}

/// Output format for `synapse-proxy` `tracing` events (`SYNAPSE_PROXY_LOG_FORMAT`,
/// falling back to `SYNAPSE_LOG_FORMAT`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProxyLogFormat {
    #[default]
    Text,
    Json,
}

impl ProxyLogFormat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Json => "json",
        }
    }

    pub fn from_env(env: &HashMap<String, String>) -> anyhow::Result<Self> {
        Ok(Self::from_env_opt(env)?.unwrap_or_default())
    }

    fn from_env_opt(env: &HashMap<String, String>) -> anyhow::Result<Option<Self>> {
        let raw = env
            .get("SYNAPSE_PROXY_LOG_FORMAT")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                env.get("SYNAPSE_LOG_FORMAT")
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
            });
        let Some(raw) = raw else {
            return Ok(None);
        };
        match raw.to_ascii_lowercase().as_str() {
            "text" => Ok(Some(Self::Text)),
            "json" => Ok(Some(Self::Json)),
            _ => anyhow::bail!("unknown SYNAPSE_PROXY_LOG_FORMAT '{raw}' (text|json)"),
        }
    }
}

/// OpenTelemetry trace sampling strategy (`OTEL_TRACES_SAMPLER` + `OTEL_TRACES_SAMPLER_ARG`).
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum ProxyOtelTracesSampler {
    #[default]
    AlwaysOn,
    AlwaysOff,
    TraceIdRatio(f64),
    ParentBasedAlwaysOn,
    ParentBasedAlwaysOff,
    ParentBasedTraceIdRatio(f64),
}

impl ProxyOtelTracesSampler {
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

pub(crate) fn validate_otlp_http_url(raw: &str, var_name: &str) -> anyhow::Result<String> {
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

    let parsed =
        Url::parse(trimmed).map_err(|e| anyhow::anyhow!("invalid {var_name} '{raw}': {e}"))?;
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

fn parse_access_log_env_opt(env: &HashMap<String, String>) -> anyhow::Result<Option<bool>> {
    let raw = env
        .get("SYNAPSE_PROXY_ACCESS_LOG")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            env.get("SYNAPSE_ACCESS_LOG")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
        });
    let Some(raw) = raw else {
        return Ok(None);
    };
    match raw.to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(Some(true)),
        "false" | "0" => Ok(Some(false)),
        _ => anyhow::bail!("unknown SYNAPSE_PROXY_ACCESS_LOG '{raw}' (true|false)"),
    }
}

/// Outbound SPIFFE mTLS and OAuth 2.0 / DPoP identity settings.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct IdentityConfig {
    #[serde(default)]
    pub spiffe: Option<ProxySpiffeConfig>,
    #[serde(default)]
    pub dpop: Option<ProxyDpopConfig>,
}

/// Outbound SPIFFE X.509-SVID mTLS settings.
#[derive(Debug, Clone, Deserialize)]
pub struct ProxySpiffeConfig {
    #[serde(default)]
    pub dir: Option<String>,
    #[serde(default)]
    pub cert_path: Option<String>,
    #[serde(default)]
    pub key_path: Option<String>,
    #[serde(default)]
    pub bundle_path: Option<String>,
    #[serde(default)]
    pub server_trust_domains: Vec<String>,
    #[serde(default = "default_spiffe_refresh_secs")]
    pub refresh_secs: u64,
}

/// Outbound RFC 8693 Token Exchange + RFC 9449 DPoP proof signing settings.
#[derive(Debug, Clone, Deserialize)]
pub struct ProxyDpopConfig {
    pub token_url: String,
    #[serde(default)]
    pub audience: Option<String>,
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub tenant_context_key: Option<String>,
    #[serde(default)]
    pub user_context_key: Option<String>,
    #[serde(default)]
    pub subject_token_context_key: Option<String>,
    #[serde(default = "default_subject_token_type")]
    pub subject_token_type: String,
}

/// Outbound authentication mode applied to a route.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RouteAuth {
    #[default]
    None,
    Dpop,
}

/// Context sources. `static_values` are TOML literals; `env` maps a context key
/// to the env var it is read from at startup.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ContextConfig {
    #[serde(default, rename = "static")]
    pub static_values: HashMap<String, String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Route {
    #[serde(default)]
    pub name: Option<String>,
    pub path_prefix: String,
    pub upstream: String,
    #[serde(default)]
    pub strip_prefix: bool,
    #[serde(default)]
    pub methods: Vec<String>,
    #[serde(default)]
    pub auth: RouteAuth,
    /// Cycle-1 sugar: static headers injected on every forwarded request.
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default)]
    pub require_context: Vec<String>,
    #[serde(default)]
    pub request_steps: Vec<RequestStep>,
    #[serde(default)]
    pub response_steps: Vec<ResponseStep>,
}

impl Route {
    /// Metrics/label identifier: explicit `name`, else `path_prefix`.
    pub fn label(&self) -> &str {
        self.name.as_deref().unwrap_or(&self.path_prefix)
    }
}

/// A request-pipeline step: a built-in (externally tagged by key) or a named
/// custom transform.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestStep {
    Inject(InjectSpec),
    Wrap(WrapSpec),
    Transform(String),
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResponseStep {
    ErrorRemap(ErrorRemapSpec),
    Transform(String),
}

/// Inject a context value or constant into a header or a (dotted) body path.
/// Exactly one of `header`/`body` and one of `from_context`/`const` must be set;
/// validated when the transform is built (Task 4).
#[derive(Debug, Clone, Deserialize)]
pub struct InjectSpec {
    #[serde(default)]
    pub header: Option<String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub from_context: Option<String>,
    #[serde(default, rename = "const")]
    pub constant: Option<Value>,
}

/// Nest the incoming JSON body under `under` and inject sibling body fields.
#[derive(Debug, Clone, Deserialize)]
pub struct WrapSpec {
    pub under: String,
    #[serde(default)]
    pub inject: Vec<InjectSpec>,
}

/// Map an upstream status to a normalized `{error, detail}` body (status kept).
#[derive(Debug, Clone, Deserialize)]
pub struct ErrorRemapSpec {
    pub when_status: u16,
    pub error: String,
    #[serde(default)]
    pub detail: Option<String>,
}

impl Config {
    pub fn load() -> anyhow::Result<Self> {
        let env: HashMap<String, String> = std::env::vars().collect();
        let path = env
            .get("SYNAPSE_PROXY_CONFIG_PATH")
            .cloned()
            .unwrap_or_else(|| "synapse-proxy.toml".to_string());
        let content =
            std::fs::read_to_string(&path).map_err(|e| anyhow::anyhow!("reading {path}: {e}"))?;
        let mut config = Self::from_toml_str(&content)?;
        config.apply_env_map(&env)?;
        Ok(config)
    }

    pub fn from_toml_str(s: &str) -> anyhow::Result<Self> {
        let mut cfg: Self = toml::from_str(s)?;
        if let Some(ref raw_ep) = cfg.otlp_endpoint {
            cfg.otlp_endpoint = Some(validate_otlp_http_url(raw_ep, "otlp_endpoint")?);
        }
        if let Some(ref raw_traces) = cfg.otlp_traces_endpoint {
            cfg.otlp_traces_endpoint =
                Some(validate_otlp_http_url(raw_traces, "otlp_traces_endpoint")?);
        } else if let Some(ref base) = cfg.otlp_endpoint {
            cfg.otlp_traces_endpoint = Some(format!("{base}/v1/traces"));
        }
        Ok(cfg)
    }

    /// Overlay environment variable settings (`SYNAPSE_PROXY_ADDR`,
    /// `SYNAPSE_PROXY_LOG_FORMAT` / `SYNAPSE_LOG_FORMAT`,
    /// `SYNAPSE_PROXY_ACCESS_LOG` / `SYNAPSE_ACCESS_LOG`,
    /// `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` / `OTEL_EXPORTER_OTLP_ENDPOINT`,
    /// `OTEL_SERVICE_NAME`, and `OTEL_TRACES_SAMPLER` + `OTEL_TRACES_SAMPLER_ARG`).
    pub fn apply_env_map(&mut self, env: &HashMap<String, String>) -> anyhow::Result<()> {
        if let Some(addr) = env
            .get("SYNAPSE_PROXY_ADDR")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            self.addr = addr.to_string();
        }
        if let Some(fmt) = ProxyLogFormat::from_env_opt(env)? {
            self.log_format = fmt;
        }
        if let Some(access_log) = parse_access_log_env_opt(env)? {
            self.access_log = access_log;
        }
        if let Some(svc) = env
            .get("OTEL_SERVICE_NAME")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            self.otel_service_name = svc.to_string();
        }
        self.otel_traces_sampler = ProxyOtelTracesSampler::from_env(env)?;

        if let Some(base_raw) = env
            .get("OTEL_EXPORTER_OTLP_ENDPOINT")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            let normalized = validate_otlp_http_url(base_raw, "OTEL_EXPORTER_OTLP_ENDPOINT")?;
            self.otlp_endpoint = Some(normalized.clone());
            self.otlp_traces_endpoint = Some(format!("{normalized}/v1/traces"));
        }
        if let Some(explicit_traces) = env
            .get("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            self.otlp_traces_endpoint = Some(validate_otlp_http_url(
                explicit_traces,
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
            )?);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"
        addr = "0.0.0.0:8787"
        admin_addr = "127.0.0.1:8788"
        metrics_addr = "0.0.0.0:9090"
        [context]
        static = { tenant = "acme" }
        env = { org = "BROKER_ORG_ID" }
        [[routes]]
        name = "cortex"
        path_prefix = "/v1/cortex"
        upstream = "http://cortex:8080"
        strip_prefix = true
        methods = ["POST"]
        require_context = ["org"]
        request_steps = [
          { inject = { header = "X-Tenant-Id", from_context = "org" } },
          { inject = { header = "X-User-Id", const = "_default" } },
        ]
        [[routes]]
        name = "call"
        path_prefix = "/v1/call"
        upstream = "http://up:8080"
        request_steps = [ { wrap = { under = "request", inject = [ { body = "org", from_context = "org" } ] } } ]
        response_steps = [ { error_remap = { when_status = 401, error = "auth_expired" } } ]
    "#;

    #[test]
    fn parses_listeners_context_and_steps() {
        let c = Config::from_toml_str(SAMPLE).unwrap();
        assert_eq!(c.admin_addr, "127.0.0.1:8788");
        assert_eq!(c.metrics_addr, "0.0.0.0:9090");
        assert_eq!(c.log_format, ProxyLogFormat::Text);
        assert!(!c.access_log);
        assert_eq!(c.otel_service_name, "synapse-proxy");
        assert_eq!(c.otel_traces_sampler, ProxyOtelTracesSampler::AlwaysOn);
        assert!(c.otlp_traces_endpoint.is_none());
        assert_eq!(
            c.context.static_values.get("tenant").map(String::as_str),
            Some("acme")
        );
        assert_eq!(
            c.context.env.get("org").map(String::as_str),
            Some("BROKER_ORG_ID")
        );
        let cortex = &c.routes[0];
        assert_eq!(cortex.label(), "cortex");
        assert_eq!(cortex.methods, vec!["POST"]);
        assert_eq!(cortex.require_context, vec!["org"]);
        assert_eq!(cortex.request_steps.len(), 2);
        assert!(matches!(cortex.request_steps[0], RequestStep::Inject(_)));
        let call = &c.routes[1];
        assert!(matches!(call.request_steps[0], RequestStep::Wrap(_)));
        assert!(matches!(
            call.response_steps[0],
            ResponseStep::ErrorRemap(_)
        ));
    }

    #[test]
    fn label_falls_back_to_path_prefix() {
        let c = Config::from_toml_str(
            r#"[[routes]]
            path_prefix = "/x"
            upstream = "http://u""#,
        )
        .unwrap();
        assert_eq!(c.routes[0].label(), "/x");
        assert!(c.identity.spiffe.is_none());
        assert!(c.identity.dpop.is_none());
        assert_eq!(c.routes[0].auth, RouteAuth::None);
    }

    #[test]
    fn parses_identity_spiffe_dpop_and_route_auth() {
        let c = Config::from_toml_str(
            r#"
            [identity.spiffe]
            dir = "/var/run/secrets/spiffe.io"
            server_trust_domains = ["acme.internal"]

            [identity.dpop]
            token_url = "https://gateway.acme.internal/oauth/token"
            audience = "synapse-gateway"
            scope = "llm:chat"
            tenant_context_key = "tenant"
            user_context_key = "user"
            subject_token_context_key = "user_jwt"

            [[routes]]
            name = "llm"
            path_prefix = "/v1"
            upstream = "https://gateway.acme.internal"
            auth = "dpop"
            "#,
        )
        .unwrap();

        let spiffe = c.identity.spiffe.expect("spiffe config");
        assert_eq!(spiffe.dir.as_deref(), Some("/var/run/secrets/spiffe.io"));
        assert!(spiffe.cert_path.is_none());
        assert!(spiffe.key_path.is_none());
        assert!(spiffe.bundle_path.is_none());
        assert_eq!(spiffe.server_trust_domains, vec!["acme.internal"]);
        assert_eq!(spiffe.refresh_secs, 30);

        let dpop = c.identity.dpop.expect("dpop config");
        assert_eq!(dpop.token_url, "https://gateway.acme.internal/oauth/token");
        assert_eq!(dpop.audience.as_deref(), Some("synapse-gateway"));
        assert_eq!(dpop.scope.as_deref(), Some("llm:chat"));
        assert_eq!(dpop.tenant_context_key.as_deref(), Some("tenant"));
        assert_eq!(dpop.user_context_key.as_deref(), Some("user"));
        assert_eq!(dpop.subject_token_context_key.as_deref(), Some("user_jwt"));
        assert_eq!(
            dpop.subject_token_type,
            "urn:ietf:params:oauth:token-type:access_token"
        );

        assert_eq!(c.routes[0].auth, RouteAuth::Dpop);
    }

    #[test]
    fn log_format_access_log_and_otel_env_precedence_and_validation() {
        let env_from = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect()
        };

        // Fallback to SYNAPSE_LOG_FORMAT and SYNAPSE_ACCESS_LOG when proxy-specific vars are unset/blank
        let mut cfg = Config::from_toml_str("").unwrap();
        cfg.apply_env_map(&env_from(&[
            ("SYNAPSE_PROXY_LOG_FORMAT", "  "),
            ("SYNAPSE_LOG_FORMAT", "JSON"),
            ("SYNAPSE_PROXY_ACCESS_LOG", ""),
            ("SYNAPSE_ACCESS_LOG", "1"),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318/"),
            ("OTEL_SERVICE_NAME", "custom-proxy"),
            ("OTEL_TRACES_SAMPLER", "parentbased_traceidratio"),
            ("OTEL_TRACES_SAMPLER_ARG", "0.25"),
        ]))
        .unwrap();
        assert_eq!(cfg.log_format, ProxyLogFormat::Json);
        assert!(cfg.access_log);
        assert_eq!(
            cfg.otlp_traces_endpoint.as_deref(),
            Some("http://collector:4318/v1/traces")
        );
        assert_eq!(cfg.otel_service_name, "custom-proxy");
        assert_eq!(
            cfg.otel_traces_sampler,
            ProxyOtelTracesSampler::ParentBasedTraceIdRatio(0.25)
        );

        // Explicit SYNAPSE_PROXY_* and OTEL_EXPORTER_OTLP_TRACES_ENDPOINT win
        cfg.apply_env_map(&env_from(&[
            ("SYNAPSE_PROXY_LOG_FORMAT", "text"),
            ("SYNAPSE_LOG_FORMAT", "json"),
            ("SYNAPSE_PROXY_ACCESS_LOG", "false"),
            ("SYNAPSE_ACCESS_LOG", "true"),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318"),
            (
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                "https://traces.acme.internal:4318/custom/traces",
            ),
        ]))
        .unwrap();
        assert_eq!(cfg.log_format, ProxyLogFormat::Text);
        assert!(!cfg.access_log);
        assert_eq!(
            cfg.otlp_traces_endpoint.as_deref(),
            Some("https://traces.acme.internal:4318/custom/traces")
        );

        // Invalid log format bails with exact message
        let bad_fmt = ProxyLogFormat::from_env(&env_from(&[("SYNAPSE_PROXY_LOG_FORMAT", "yaml")]))
            .unwrap_err();
        assert_eq!(
            bad_fmt.to_string(),
            "unknown SYNAPSE_PROXY_LOG_FORMAT 'yaml' (text|json)"
        );

        // Invalid access log boolean bails
        let mut cfg_bad_al = Config::from_toml_str("").unwrap();
        assert!(cfg_bad_al
            .apply_env_map(&env_from(&[("SYNAPSE_PROXY_ACCESS_LOG", "yes_please")]))
            .is_err());

        // Invalid OTLP endpoint (userinfo, query, fragment, wrong scheme) bails
        for bad_ep in [
            "ftp://collector:4318",
            "http://user:pass@collector:4318/v1/traces",
            "http://collector:4318/v1/traces?token=secret",
            "http://collector:4318/v1/traces#frag",
        ] {
            let mut c = Config::from_toml_str("").unwrap();
            assert!(
                c.apply_env_map(&env_from(&[("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", bad_ep)]))
                    .is_err(),
                "expected `{bad_ep}` to be rejected"
            );
        }

        // Invalid sampler or out-of-range sampler arg bails
        assert!(
            ProxyOtelTracesSampler::from_env(&env_from(&[("OTEL_TRACES_SAMPLER", "bogus")]))
                .is_err()
        );
        assert!(ProxyOtelTracesSampler::from_env(&env_from(&[
            ("OTEL_TRACES_SAMPLER", "traceidratio"),
            ("OTEL_TRACES_SAMPLER_ARG", "1.5"),
        ]))
        .is_err());
    }
}
