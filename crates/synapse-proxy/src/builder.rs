//! Compile parsed config + a transform registry into ready-to-serve routes.
//! The binary uses built-ins only; library consumers register custom transforms
//! by name before `build()`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use synapse_identity::{SpiffeCredentials, SpiffeSourceConfig};

use crate::config::{
    validate_otlp_http_url, Config, ProxyLogFormat, ProxyOtelTracesSampler, ProxySpiffeConfig,
    RequestStep, ResponseStep, Route, RouteAuth,
};
use crate::context::ContextStore;
use crate::dpop_client::DpopTokenManager;
use crate::transform::error_remap::ErrorRemap;
use crate::transform::inject::Inject;
use crate::transform::wrap::Wrap;
use crate::transform::{RequestTransform, ResponseTransform, TransformRegistry};

pub struct CompiledRoute {
    pub name: String,
    pub path_prefix: String,
    pub upstream: String,
    pub strip_prefix: bool,
    pub methods: Vec<String>, // upper-case; empty = any
    pub auth: RouteAuth,
    pub require_context: Vec<String>,
    pub request: Vec<Arc<dyn RequestTransform>>,
    pub response: Vec<Arc<dyn ResponseTransform>>,
}

impl std::fmt::Debug for CompiledRoute {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledRoute")
            .field("name", &self.name)
            .field("path_prefix", &self.path_prefix)
            .field("upstream", &self.upstream)
            .field("strip_prefix", &self.strip_prefix)
            .field("methods", &self.methods)
            .field("auth", &self.auth)
            .field("require_context", &self.require_context)
            .field("request_len", &self.request.len())
            .field("response_len", &self.response.len())
            .finish()
    }
}

/// RAII guard that aborts the background SPIFFE X.509-SVID reload task on drop.
pub struct SpiffeWatcherGuard(Option<tokio::task::JoinHandle<()>>);

impl std::fmt::Debug for SpiffeWatcherGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpiffeWatcherGuard")
            .field("active", &self.0.is_some())
            .finish()
    }
}

impl SpiffeWatcherGuard {
    /// Spawn the periodic SPIFFE SVID reload watcher if SPIFFE mTLS is configured
    /// and a Tokio runtime is active (`Handle::try_current()`), returning `None`
    /// without panicking when called from a synchronous context without a runtime.
    pub fn spawn(spiffe: Option<&(Arc<SpiffeCredentials>, Duration)>) -> Option<Arc<Self>> {
        let (creds, interval) = spiffe?;
        let handle = tokio::runtime::Handle::try_current().ok()?;
        let creds = Arc::clone(creds);
        let interval = *interval;
        let _enter = handle.enter();
        let join_handle = creds.spawn_watcher(interval);
        Some(Arc::new(Self(Some(join_handle))))
    }
}

impl Drop for SpiffeWatcherGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

pub struct BuiltProxy {
    pub routes: Vec<CompiledRoute>,
    pub context: Arc<ContextStore>,
    pub spiffe: Option<(Arc<SpiffeCredentials>, Duration)>,
    pub client_tls: Option<rustls::ClientConfig>,
    pub dpop: Option<Arc<DpopTokenManager>>,
    pub log_format: ProxyLogFormat,
    pub access_log: bool,
    pub otlp_endpoint: Option<String>,
    pub otlp_traces_endpoint: Option<String>,
    pub otel_service_name: String,
    pub otel_traces_sampler: ProxyOtelTracesSampler,
    pub admin_addr: String,
    pub metrics_addr: String,
    pub addr: String,
}

impl std::fmt::Debug for BuiltProxy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuiltProxy")
            .field("routes", &self.routes)
            .field("spiffe_enabled", &self.spiffe.is_some())
            .field("client_tls_enabled", &self.client_tls.is_some())
            .field("dpop_enabled", &self.dpop.is_some())
            .field("log_format", &self.log_format)
            .field("access_log", &self.access_log)
            .field("otlp_traces_endpoint", &self.otlp_traces_endpoint)
            .field("otel_service_name", &self.otel_service_name)
            .field("otel_traces_sampler", &self.otel_traces_sampler)
            .field("admin_addr", &self.admin_addr)
            .field("metrics_addr", &self.metrics_addr)
            .field("addr", &self.addr)
            .finish()
    }
}

pub struct ProxyBuilder {
    config: Config,
    registry: TransformRegistry,
}

impl ProxyBuilder {
    pub fn from_config(config: Config) -> Self {
        Self {
            config,
            registry: TransformRegistry::default(),
        }
    }
    pub fn request_transform(
        mut self,
        name: impl Into<String>,
        t: Arc<dyn RequestTransform>,
    ) -> Self {
        self.registry.register_request(name, t);
        self
    }
    pub fn response_transform(
        mut self,
        name: impl Into<String>,
        t: Arc<dyn ResponseTransform>,
    ) -> Self {
        self.registry.register_response(name, t);
        self
    }

    /// Build the context store (static ⊕ env, env wins), validate SPIFFE/DPoP
    /// identity settings synchronously, and compile every route.
    pub fn build(self) -> anyhow::Result<BuiltProxy> {
        let mut base: HashMap<String, String> = self.config.context.static_values.clone();
        for (key, var) in &self.config.context.env {
            if let Ok(val) = std::env::var(var) {
                if !val.trim().is_empty() {
                    base.insert(key.clone(), val); // env precedence over static
                }
            }
        }
        let context = Arc::new(ContextStore::new(base));

        let (spiffe, client_tls) = match self.config.identity.spiffe.as_ref() {
            Some(spiffe_cfg) => {
                let (creds, tls_cfg, refresh_interval) = build_spiffe_client(spiffe_cfg)?;
                (Some((creds, refresh_interval)), Some(tls_cfg))
            }
            None => (None, None),
        };

        let dpop = match self.config.identity.dpop {
            Some(dpop_cfg) => Some(Arc::new(
                DpopTokenManager::new(dpop_cfg).context("initializing [identity.dpop]")?,
            )),
            None => None,
        };

        for r in &self.config.routes {
            if r.auth == RouteAuth::Dpop && dpop.is_none() {
                anyhow::bail!(
                    "route '{}' sets auth = \"dpop\" but [identity.dpop] is not configured",
                    r.label()
                );
            }
        }

        let routes = self
            .config
            .routes
            .iter()
            .map(|r| compile_route(r, &self.registry))
            .collect::<anyhow::Result<Vec<_>>>()?;

        let otlp_endpoint = self
            .config
            .otlp_endpoint
            .as_deref()
            .map(|ep| validate_otlp_http_url(ep, "otlp_endpoint"))
            .transpose()?;
        let otlp_traces_endpoint = match self.config.otlp_traces_endpoint.as_deref() {
            Some(ep) => Some(validate_otlp_http_url(ep, "otlp_traces_endpoint")?),
            None => otlp_endpoint
                .as_deref()
                .map(|base| format!("{base}/v1/traces")),
        };

        Ok(BuiltProxy {
            routes,
            context,
            spiffe,
            client_tls,
            dpop,
            log_format: self.config.log_format,
            access_log: self.config.access_log,
            otlp_endpoint,
            otlp_traces_endpoint,
            otel_service_name: self.config.otel_service_name,
            otel_traces_sampler: self.config.otel_traces_sampler,
            admin_addr: self.config.admin_addr.clone(),
            metrics_addr: self.config.metrics_addr.clone(),
            addr: self.config.addr.clone(),
        })
    }
}

fn build_spiffe_client(
    cfg: &ProxySpiffeConfig,
) -> anyhow::Result<(Arc<SpiffeCredentials>, rustls::ClientConfig, Duration)> {
    if cfg.refresh_secs == 0 {
        anyhow::bail!("[identity.spiffe] refresh_secs must be >= 1");
    }

    let src = match (&cfg.cert_path, &cfg.key_path, &cfg.bundle_path) {
        (Some(cert), Some(key), Some(bundle)) => SpiffeSourceConfig {
            cert_path: PathBuf::from(cert),
            key_path: PathBuf::from(key),
            bundle_path: PathBuf::from(bundle),
        },
        _ => {
            let Some(ref dir) = cfg.dir else {
                anyhow::bail!(
                    "[identity.spiffe] requires either 'dir' or all of 'cert_path', 'key_path', and 'bundle_path'"
                );
            };
            let mut src = SpiffeSourceConfig::from_dir(dir)
                .with_context(|| format!("detecting SPIFFE SVID layout in '{dir}'"))?;
            if let Some(ref cert) = cfg.cert_path {
                src.cert_path = PathBuf::from(cert);
            }
            if let Some(ref key) = cfg.key_path {
                src.key_path = PathBuf::from(key);
            }
            if let Some(ref bundle) = cfg.bundle_path {
                src.bundle_path = PathBuf::from(bundle);
            }
            src
        }
    };

    let creds = SpiffeCredentials::load(src).context("loading [identity.spiffe] credentials")?;
    let trust_domains = if cfg.server_trust_domains.is_empty() {
        vec![creds.current_spiffe_id().trust_domain().to_string()]
    } else {
        cfg.server_trust_domains.clone()
    };
    let mut client_tls = creds
        .client_tls_config(trust_domains)
        .context("building [identity.spiffe] client TLS config")?;
    client_tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

    Ok((creds, client_tls, Duration::from_secs(cfg.refresh_secs)))
}

fn compile_route(r: &Route, reg: &TransformRegistry) -> anyhow::Result<CompiledRoute> {
    let mut request: Vec<Arc<dyn RequestTransform>> = Vec::new();
    // cycle-1 sugar: static headers become inject steps first.
    for (name, value) in &r.headers {
        request.push(Arc::new(Inject::from_spec(&crate::config::InjectSpec {
            header: Some(name.clone()),
            body: None,
            from_context: None,
            constant: Some(serde_json::Value::String(value.clone())),
        })?));
    }
    for step in &r.request_steps {
        request.push(match step {
            RequestStep::Inject(s) => Arc::new(Inject::from_spec(s)?),
            RequestStep::Wrap(s) => Arc::new(Wrap::from_spec(s)?),
            RequestStep::Transform(name) => reg.request.get(name).cloned().ok_or_else(|| {
                anyhow::anyhow!(
                    "unknown request transform '{name}' on route '{}'",
                    r.label()
                )
            })?,
        });
    }
    let mut response: Vec<Arc<dyn ResponseTransform>> = Vec::new();
    for step in &r.response_steps {
        response.push(match step {
            ResponseStep::ErrorRemap(s) => Arc::new(ErrorRemap::from_spec(s)?),
            ResponseStep::Transform(name) => reg.response.get(name).cloned().ok_or_else(|| {
                anyhow::anyhow!(
                    "unknown response transform '{name}' on route '{}'",
                    r.label()
                )
            })?,
        });
    }
    Ok(CompiledRoute {
        name: crate::proxy::sanitize_log_field(r.label()),
        path_prefix: r.path_prefix.clone(),
        upstream: r.upstream.clone(),
        strip_prefix: r.strip_prefix,
        methods: r.methods.iter().map(|m| m.to_ascii_uppercase()).collect(),
        auth: r.auth,
        require_context: r.require_context.clone(),
        request,
        response,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compiles_builtins_and_sugar() {
        let cfg = Config::from_toml_str(
            r#"
            [[routes]]
            name = "r"
            path_prefix = "/x"
            upstream = "http://u"
            headers = { x-static = "v" }
            request_steps = [ { inject = { header = "X-Org", from_context = "org" } } ]
            response_steps = [ { error_remap = { when_status = 401, error = "auth_expired" } } ]
        "#,
        )
        .unwrap();
        let built = ProxyBuilder::from_config(cfg).build().unwrap();
        let route = &built.routes[0];
        assert_eq!(route.request.len(), 2); // static header sugar + inject step
        assert_eq!(route.response.len(), 1);
    }

    #[test]
    fn unknown_named_transform_fails_fast() {
        let cfg = Config::from_toml_str(
            r#"
            [[routes]]
            path_prefix = "/x"
            upstream = "http://u"
            request_steps = [ { transform = "nope" } ]
        "#,
        )
        .unwrap();
        let err = ProxyBuilder::from_config(cfg).build().unwrap_err();
        assert!(err.to_string().contains("unknown request transform 'nope'"));
    }

    #[test]
    fn dpop_route_without_identity_dpop_fails_fast() {
        let cfg = Config::from_toml_str(
            r#"
            [[routes]]
            name = "llm"
            path_prefix = "/v1"
            upstream = "https://gw.local"
            auth = "dpop"
        "#,
        )
        .unwrap();
        let err = ProxyBuilder::from_config(cfg).build().unwrap_err();
        assert_eq!(
            err.to_string(),
            "route 'llm' sets auth = \"dpop\" but [identity.dpop] is not configured"
        );
    }

    #[test]
    fn spiffe_zero_refresh_secs_fails_fast() {
        let cfg = Config::from_toml_str(
            r#"
            [identity.spiffe]
            dir = "/var/run/secrets/spiffe.io"
            refresh_secs = 0
        "#,
        )
        .unwrap();
        let err = ProxyBuilder::from_config(cfg).build().unwrap_err();
        assert!(err
            .to_string()
            .contains("[identity.spiffe] refresh_secs must be >= 1"));
    }

    #[test]
    fn sanitizes_control_chars_in_compiled_route_name() {
        let cfg = Config::from_toml_str(
            "[[routes]]\nname = \"llm\\r\\n\\t\\u001b[31mroute\"\npath_prefix = \"/v1\"\nupstream = \"http://u\"\n",
        )
        .unwrap();
        let built = ProxyBuilder::from_config(cfg).build().unwrap();
        assert_eq!(built.routes[0].name, "llm????[31mroute");
    }
}
