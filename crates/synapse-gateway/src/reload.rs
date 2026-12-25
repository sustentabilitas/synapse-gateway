//! Zero-downtime configuration hot-reload coordinator, admin HTTP endpoints,
//! Kubernetes ConfigMap/file fingerprint poller, and `SIGHUP` listener.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::ai_task_type::AiTaskTypeTable;
use crate::config::{vertex_project_from_env, Config, ProviderValidation};
use crate::embeddings::openai::OpenAiEmbedder;
use crate::embeddings::vertex::VertexEmbedder;
use crate::embeddings::EmbeddingProvider;
use crate::extensions::ExtensionChain;
use crate::gateway::{Gateway, GatewaySnapshot, GatewaySnapshotParts};
use crate::guard::{
    validate_a2a_policy_refs, validate_approval_gate_requires_shared_admin,
    validate_approve_only_on_a2a, validate_approve_requires_tasks_enabled, validate_guardrails,
    validate_mcp_policy_refs, GuardrailsConfig, Policy,
};
use crate::jev_native::JevNativeProvider;
use crate::ledger::LedgerHandle;
use crate::pricing::PricingTable;
use crate::providers::vertex_auth::VertexAuth;
use crate::providers::{unsatisfiable_providers, Catalog};
use crate::quotas::{QuotaPolicy, QuotaRuleConfig};
use crate::rbac::{AccessPolicy, AccessRuleConfig};
use crate::routing::embeddings::{EmbeddingEntry, EmbeddingRouteTable};
use crate::routing::executor::StreamTimeouts;
use crate::routing::harness_table::HarnessRouteTable;
use crate::routing::table::{RouteEntry, RouteTable};
use crate::telemetry::GatewayMetrics;
use crate::vertex_native::VertexNativeProvider;

const MIN_WATCH_INTERVAL: Duration = Duration::from_millis(25);
const A2A_SEED_HTTP_TIMEOUT: Duration = Duration::from_secs(15);

/// Source that initiated a configuration load or hot-reload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReloadTrigger {
    Startup,
    Http,
    Watch,
    Sighup,
    K8s,
}

impl ReloadTrigger {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Startup => "startup",
            Self::Http => "http",
            Self::Watch => "watch",
            Self::Sighup => "sighup",
            Self::K8s => "k8s",
        }
    }
}

/// Summary returned by `POST /internal/reload` and `GET /internal/reload/status`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct ReloadSummary {
    pub status: String,
    pub revision: u64,
    pub loaded_at: DateTime<Utc>,
    pub routes: usize,
    pub embedding_routes: usize,
    pub harnesses: usize,
    pub guardrail_policies: usize,
    pub access_rules: usize,
    pub extensions: usize,
    pub quota_rules: usize,
    pub mcp_servers: usize,
    pub a2a_agents: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// Candidate validation or load failure leaving the active snapshot untouched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReloadError {
    pub message: String,
    pub revision: u64,
}

impl std::fmt::Display for ReloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "configuration reload failed (active revision {}): {}",
            self.revision, self.message
        )
    }
}

impl std::error::Error for ReloadError {}

/// Declarative A2A agent specification from `a2a.toml` (`Seed` fetches `card_url`)
/// or from a Kubernetes `SynapseA2aAgent` CRD (`Inline` carries `card` directly,
/// `Seed` fetches `card_url`).
#[derive(Debug, Clone)]
pub enum DeclarativeA2aEntry {
    Seed(synapse_a2a::A2aSeedAgent),
    Inline(synapse_a2a::A2aRegistration),
}

impl DeclarativeA2aEntry {
    pub fn id(&self) -> &str {
        match self {
            Self::Seed(seed) => &seed.id,
            Self::Inline(reg) => &reg.id,
        }
    }

    pub fn policy(&self) -> Option<&str> {
        match self {
            Self::Seed(seed) => seed.policy.as_deref(),
            Self::Inline(reg) => reg.policy.as_deref(),
        }
    }

    /// See [`synapse_a2a::registry::RegisteredA2aAgent::requires_approval`].
    pub fn requires_approval(&self) -> bool {
        match self {
            Self::Seed(seed) => seed.requires_approval,
            Self::Inline(reg) => reg.requires_approval,
        }
    }
}

/// Overlay entries merged on top of base TOML files during candidate construction.
#[derive(Debug, Clone, Default)]
pub struct ConfigOverlay {
    pub routes: BTreeMap<String, RouteEntry>,
    pub embed_routes: BTreeMap<String, EmbeddingEntry>,
    pub ai_task_types: BTreeMap<String, String>,
    pub guardrail_policies: BTreeMap<String, Policy>,
    pub has_access_policy: bool,
    pub access_rules: Vec<AccessRuleConfig>,
    pub has_quota_policy: bool,
    pub quota_rules: Vec<QuotaRuleConfig>,
    pub mcp_servers: BTreeMap<String, synapse_mcp::McpRegistration>,
    pub a2a_agents: BTreeMap<String, DeclarativeA2aEntry>,
}

/// Dynamic overlay provider (e.g. Kubernetes CRD store) consulted on every load/reload.
pub trait OverlaySource: Send + Sync {
    fn build_overlay(&self, env: &HashMap<String, String>) -> anyhow::Result<ConfigOverlay>;
}

/// Read an optional UTF-8 file from disk. Returns `Ok(None)` **only** when the
/// path and its symlink metadata both report `ErrorKind::NotFound` (`is_truly_absent`).
/// Broken ConfigMap symlinks, directories, or permission errors return `Err`.
pub fn read_optional_file(path: &str, label: &str) -> anyhow::Result<Option<String>> {
    let p = Path::new(path);
    match std::fs::read_to_string(p) {
        Ok(raw) => Ok(Some(raw)),
        Err(err) if is_truly_absent(p, &err) => Ok(None),
        Err(err) => Err(err).with_context(|| format!("reading {label} '{path}'")),
    }
}

fn is_truly_absent(path: &Path, read_err: &std::io::Error) -> bool {
    read_err.kind() == std::io::ErrorKind::NotFound
        && matches!(
            std::fs::symlink_metadata(path),
            Err(ref meta_err) if meta_err.kind() == std::io::ErrorKind::NotFound
        )
}

#[derive(Default)]
struct CoordinatorMeta {
    last_error: Option<String>,
}

/// Coordinates atomic, all-or-nothing configuration reloads across [`Gateway`],
/// [`synapse_a2a::A2aRegistry`], and [`synapse_mcp::McpRegistry`].
pub struct ReloadCoordinator {
    config: Config,
    gateway: Arc<Gateway>,
    a2a_registry: Arc<synapse_a2a::A2aRegistry>,
    mcp_registry: Arc<synapse_mcp::McpRegistry>,
    overlay: Option<Arc<dyn OverlaySource>>,
    seed_http_client: reqwest::Client,
    fallback_vertex_auth: Arc<VertexAuth>,
    reload_lock: tokio::sync::Mutex<CoordinatorMeta>,
}

struct ParsedCandidateInputs {
    routes: RouteTable,
    embed_routes: EmbeddingRouteTable,
    embedders: HashMap<String, Arc<dyn EmbeddingProvider>>,
    catalog: Catalog,
    pricing: PricingTable,
    guardrails: Option<GuardrailsConfig>,
    ai_task_types: AiTaskTypeTable,
    harnesses: HarnessRouteTable,
    access_policy: AccessPolicy,
    extensions: ExtensionChain,
    quota_policy: QuotaPolicy,
    mcp_registrations: Vec<synapse_mcp::McpRegistration>,
    a2a_entries: BTreeMap<String, DeclarativeA2aEntry>,
}

impl ReloadCoordinator {
    /// Bootstrap the initial [`Gateway`] (`revision == 1`), [`synapse_a2a::A2aRegistry`],
    /// and [`synapse_mcp::McpRegistry`] from `config` + optional `overlay`.
    pub async fn bootstrap(
        config: Config,
        ledger: LedgerHandle,
        metrics: Arc<GatewayMetrics>,
        overlay: Option<Arc<dyn OverlaySource>>,
    ) -> anyhow::Result<Arc<Self>> {
        Self::bootstrap_with_uhp_runner(config, ledger, metrics, overlay, None).await
    }

    /// Like [`Self::bootstrap`], attaching an optional UHP harness runner to [`Gateway`].
    pub async fn bootstrap_with_uhp_runner(
        config: Config,
        ledger: LedgerHandle,
        metrics: Arc<GatewayMetrics>,
        overlay: Option<Arc<dyn OverlaySource>>,
        uhp_runner: Option<Arc<dyn crate::harness_planner::UhpRunner>>,
    ) -> anyhow::Result<Arc<Self>> {
        Self::bootstrap_with_tracer(
            config,
            ledger,
            metrics,
            crate::trace_ctx::GatewayTracer::noop(),
            overlay,
            uhp_runner,
            None,
        )
        .await
    }

    /// Like [`Self::bootstrap_with_uhp_runner`], attaching an OpenTelemetry
    /// [`crate::trace_ctx::GatewayTracer`] and an optional A2A durable task
    /// broker (spec §5.2). `task_broker` is connected once, at boot, and
    /// lives on the one persistent [`Gateway`] this constructs — `reload()`
    /// only ever swaps that `Gateway`'s [`GatewaySnapshot`], never rebuilds
    /// the `Gateway` itself, so the broker (and the store connection behind
    /// it) survives every config reload untouched.
    pub async fn bootstrap_with_tracer(
        config: Config,
        ledger: LedgerHandle,
        metrics: Arc<GatewayMetrics>,
        tracer: crate::trace_ctx::GatewayTracer,
        overlay: Option<Arc<dyn OverlaySource>>,
        uhp_runner: Option<Arc<dyn crate::harness_planner::UhpRunner>>,
        task_broker: Option<Arc<crate::tasks::machine::TaskBroker>>,
    ) -> anyhow::Result<Arc<Self>> {
        let seed_http_client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(A2A_SEED_HTTP_TIMEOUT)
            .build()
            .context("building reqwest client for a2a seed")?;

        let fallback_vertex_auth = Arc::new(VertexAuth::from_adc());
        let build_config = config.clone();
        let build_overlay = overlay.clone();
        let build_auth = Arc::clone(&fallback_vertex_auth);
        let build_metrics = Arc::clone(&metrics);

        let (gateway, a2a_entries, mcp_registrations) =
            tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
                let vertex_location = resolve_vertex_location(&build_config.env);
                let jev_native =
                    JevNativeProvider::from_env(&build_config.env, build_config.request_timeout);
                let vertex_native = vertex_project_from_env(&build_config.env).map(|project| {
                    VertexNativeProvider::new(
                        Arc::clone(&build_auth),
                        project,
                        vertex_location.clone(),
                        build_config.request_timeout,
                        None,
                    )
                });

                let parsed = build_candidate_inputs(
                    &build_config,
                    build_overlay.as_ref(),
                    None,
                    &vertex_location,
                    &build_auth,
                    &build_metrics,
                )?;

                let needs_model_armor_auth = parsed
                    .guardrails
                    .as_ref()
                    .is_some_and(|g| g.guardrails.values().any(|p| p.model_armor.is_some()));
                let has_vertex_native = vertex_native.is_some();

                let mut builder = Gateway::builder()
                    .routes(parsed.routes)
                    .catalog(parsed.catalog)
                    .pricing(parsed.pricing)
                    .ai_task_types(parsed.ai_task_types)
                    .harnesses(parsed.harnesses)
                    .uhp_runner(uhp_runner)
                    .ledger(ledger)
                    .vertex_native(vertex_native)
                    .jev_native(jev_native)
                    .timeouts(StreamTimeouts {
                        first_chunk: build_config.request_timeout,
                        idle: build_config.stream_idle_timeout,
                    })
                    .default_tenant(build_config.default_tenant.clone())
                    .passthrough_models(build_config.passthrough_models)
                    .embed_routes(parsed.embed_routes)
                    .embed_default_input_per_mtok(build_config.embed_default_input_per_mtok)
                    .access_policy(parsed.access_policy)
                    .extensions(parsed.extensions)
                    .quota_policy(Arc::new(parsed.quota_policy))
                    .metrics(build_metrics)
                    .tracer(tracer)
                    .access_log(build_config.access_log);

                if needs_model_armor_auth && !has_vertex_native {
                    builder = builder.model_armor_auth(
                        Arc::clone(&build_auth),
                        vertex_project_from_env(&build_config.env),
                        non_global_vertex_location(&build_config.env),
                    );
                }
                if let Some(cfg) = parsed.guardrails {
                    builder = builder.guardrails(cfg);
                }
                if let Some(broker) = task_broker {
                    builder = builder.task_broker(broker);
                }

                let gateway = Arc::new(
                    parsed
                        .embedders
                        .into_iter()
                        .fold(builder, |b, (id, embedder)| b.embedder(id, embedder))
                        .build()?,
                );
                let a2a_vec: Vec<DeclarativeA2aEntry> = parsed.a2a_entries.into_values().collect();
                Ok((gateway, a2a_vec, parsed.mcp_registrations))
            })
            .await
            .context("startup candidate build task panicked")??;

        let a2a_registrations =
            resolve_declarative_a2a(a2a_entries, &seed_http_client, false).await?;

        let a2a_registry = Arc::new(synapse_a2a::A2aRegistry::new());
        a2a_registry.reconcile_declarative(a2a_registrations);

        let mcp_registry = Arc::new(synapse_mcp::McpRegistry::new());
        mcp_registry.reconcile_declarative(mcp_registrations);

        let snap = gateway.snapshot();
        let loaded_at_secs = unix_secs(snap.loaded_at);
        metrics.config_reload(
            ReloadTrigger::Startup.as_str(),
            "ok",
            Some(snap.revision),
            Some(loaded_at_secs),
        );

        let coordinator = Arc::new(Self {
            config,
            gateway,
            a2a_registry,
            mcp_registry,
            overlay,
            seed_http_client,
            fallback_vertex_auth,
            reload_lock: tokio::sync::Mutex::new(CoordinatorMeta::default()),
        });

        let summary = coordinator.summary_from_snapshot(&snap, "ok", None);
        tracing::info!(
            trigger = ReloadTrigger::Startup.as_str(),
            revision = summary.revision,
            routes = summary.routes,
            embedding_routes = summary.embedding_routes,
            harnesses = summary.harnesses,
            guardrail_policies = summary.guardrail_policies,
            access_rules = summary.access_rules,
            extensions = summary.extensions,
            quota_rules = summary.quota_rules,
            mcp_servers = summary.mcp_servers,
            a2a_agents = summary.a2a_agents,
            "initial configuration loaded"
        );

        Ok(coordinator)
    }

    pub fn gateway(&self) -> &Arc<Gateway> {
        &self.gateway
    }

    pub fn a2a_registry(&self) -> &Arc<synapse_a2a::A2aRegistry> {
        &self.a2a_registry
    }

    pub fn mcp_registry(&self) -> &Arc<synapse_mcp::McpRegistry> {
        &self.mcp_registry
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Return the active configuration snapshot's [`ReloadSummary`] along with
    /// `last_error` if the most recent reload attempt failed.
    pub async fn status(&self) -> ReloadSummary {
        let meta = self.reload_lock.lock().await;
        let snap = self.gateway.snapshot();
        self.summary_from_snapshot(&snap, "ok", meta.last_error.clone())
    }

    /// Build, cross-validate, and atomically commit a candidate configuration.
    /// Leaves the active [`GatewaySnapshot`], [`synapse_a2a::A2aRegistry`], and
    /// [`synapse_mcp::McpRegistry`] untouched if any step fails.
    pub async fn reload(&self, trigger: ReloadTrigger) -> Result<ReloadSummary, ReloadError> {
        let mut meta = self.reload_lock.lock().await;
        let prev_snap = self.gateway.snapshot();

        match self.build_candidate_snapshot(&prev_snap).await {
            Ok((candidate_snapshot, a2a_regs, mcp_regs)) => {
                let new_snap = self.gateway.swap_snapshot(candidate_snapshot);
                self.a2a_registry.reconcile_declarative(a2a_regs);
                self.mcp_registry.reconcile_declarative(mcp_regs);
                meta.last_error = None;

                let ts = unix_secs(new_snap.loaded_at);
                self.gateway.metrics().config_reload(
                    trigger.as_str(),
                    "ok",
                    Some(new_snap.revision),
                    Some(ts),
                );

                let summary = self.summary_from_snapshot(&new_snap, "reloaded", None);
                tracing::info!(
                    trigger = trigger.as_str(),
                    revision = summary.revision,
                    routes = summary.routes,
                    embedding_routes = summary.embedding_routes,
                    harnesses = summary.harnesses,
                    guardrail_policies = summary.guardrail_policies,
                    access_rules = summary.access_rules,
                    extensions = summary.extensions,
                    quota_rules = summary.quota_rules,
                    mcp_servers = summary.mcp_servers,
                    a2a_agents = summary.a2a_agents,
                    "configuration reloaded"
                );
                Ok(summary)
            }
            Err(err) => {
                let err_str = format!("{err:#}");
                let active_revision = self.gateway.revision();
                meta.last_error = Some(err_str.clone());
                self.gateway
                    .metrics()
                    .config_reload(trigger.as_str(), "error", None, None);
                tracing::warn!(
                    trigger = trigger.as_str(),
                    active_revision,
                    error = %err_str,
                    "configuration reload failed; keeping active snapshot"
                );
                Err(ReloadError {
                    message: err_str,
                    revision: active_revision,
                })
            }
        }
    }

    async fn build_candidate_snapshot(
        &self,
        prev_snap: &Arc<GatewaySnapshot>,
    ) -> anyhow::Result<(
        GatewaySnapshot,
        Vec<synapse_a2a::A2aRegistration>,
        Vec<synapse_mcp::McpRegistration>,
    )> {
        let config = self.config.clone();
        let overlay = self.overlay.clone();
        let prev = Arc::clone(prev_snap);
        let fallback_vertex_auth = Arc::clone(&self.fallback_vertex_auth);
        let jev_native = self.gateway.jev_native().cloned();
        let vertex_native = self.gateway.vertex_native().cloned();
        let model_armor_auth = self.gateway.model_armor_auth().cloned();
        let metrics = Arc::clone(self.gateway.metrics());

        let (candidate, a2a_entries, mcp_registrations) =
            tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
                let vertex_location = resolve_vertex_location(&config.env);
                let parsed = build_candidate_inputs(
                    &config,
                    overlay.as_ref(),
                    Some(&prev),
                    &vertex_location,
                    &fallback_vertex_auth,
                    &metrics,
                )?;

                let needs_model_armor_auth = parsed
                    .guardrails
                    .as_ref()
                    .is_some_and(|g| g.guardrails.values().any(|p| p.model_armor.is_some()));

                let fallback_ma = (vertex_native.is_none()
                    && model_armor_auth.is_none()
                    && needs_model_armor_auth)
                    .then(|| {
                        (
                            Arc::clone(&fallback_vertex_auth),
                            vertex_project_from_env(&config.env),
                            non_global_vertex_location(&config.env),
                        )
                    });

                let ma_auth = if vertex_native.is_some() {
                    None
                } else {
                    model_armor_auth.as_ref().or(fallback_ma.as_ref())
                };

                let guard = crate::gateway::build_guard_engine(
                    parsed.guardrails.as_ref(),
                    &parsed.routes,
                    jev_native.as_deref(),
                    ma_auth,
                    vertex_native.as_deref(),
                    metrics,
                )?;

                let candidate = GatewaySnapshot::new(GatewaySnapshotParts {
                    routes: Arc::new(parsed.routes),
                    catalog: Arc::new(parsed.catalog),
                    pricing: Arc::new(parsed.pricing),
                    embed_routes: Arc::new(parsed.embed_routes),
                    embedders: parsed.embedders,
                    guard: Arc::new(guard),
                    ai_task_types: Arc::new(parsed.ai_task_types),
                    harnesses: Arc::new(parsed.harnesses),
                    access_policy: Arc::new(parsed.access_policy),
                    extensions: Arc::new(parsed.extensions),
                    quota_policy: Arc::new(parsed.quota_policy),
                });

                let a2a_vec: Vec<DeclarativeA2aEntry> = parsed.a2a_entries.into_values().collect();
                Ok((candidate, a2a_vec, parsed.mcp_registrations))
            })
            .await
            .context("reload candidate build task panicked")??;

        let a2a_registrations =
            resolve_declarative_a2a(a2a_entries, &self.seed_http_client, true).await?;

        Ok((candidate, a2a_registrations, mcp_registrations))
    }

    fn summary_from_snapshot(
        &self,
        snap: &GatewaySnapshot,
        status: &str,
        last_error: Option<String>,
    ) -> ReloadSummary {
        ReloadSummary {
            status: status.to_string(),
            revision: snap.revision,
            loaded_at: snap.loaded_at,
            routes: snap.routes_count(),
            embedding_routes: snap.embedding_routes_count(),
            harnesses: snap.harnesses_count(),
            guardrail_policies: snap.guardrail_policies_count(),
            access_rules: snap.access_rules_count(),
            extensions: snap.extensions_count(),
            quota_rules: snap.quota_rules_count(),
            mcp_servers: self.mcp_registry.list().len(),
            a2a_agents: self.a2a_registry.list().len(),
            last_error,
        }
    }
}

fn unix_secs(dt: DateTime<Utc>) -> u64 {
    u64::try_from(dt.timestamp().max(0)).unwrap_or(0)
}

fn resolve_vertex_location(env: &HashMap<String, String>) -> String {
    env.get("VERTEX_LOCATION")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .unwrap_or("global")
        .to_string()
}

fn non_global_vertex_location(env: &HashMap<String, String>) -> Option<String> {
    env.get("VERTEX_LOCATION")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("global"))
        .map(str::to_string)
}

fn normalize_policy_name(raw: Option<String>) -> Option<String> {
    raw.and_then(|s| {
        let trimmed = s.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    })
}

fn build_candidate_inputs(
    config: &Config,
    overlay_source: Option<&Arc<dyn OverlaySource>>,
    prev_snap: Option<&GatewaySnapshot>,
    vertex_location: &str,
    fallback_vertex_auth: &Arc<VertexAuth>,
    metrics: &Arc<GatewayMetrics>,
) -> anyhow::Result<ParsedCandidateInputs> {
    let allow_absent_base = overlay_source.is_some() || config.k8s_watch;
    let overlay = match overlay_source {
        Some(source) => source.build_overlay(&config.env)?,
        None => ConfigOverlay::default(),
    };

    let (base_routes, base_embed_routes) =
        match read_optional_file(&config.routes_path, "routes file")? {
            Some(routes_raw) => {
                let r = RouteTable::from_toml_str(&routes_raw)
                    .with_context(|| format!("parsing {}", config.routes_path))?;
                let e = EmbeddingRouteTable::from_toml_str(&routes_raw)
                    .with_context(|| format!("parsing embeddings in {}", config.routes_path))?;
                (r, e)
            }
            None if allow_absent_base => (RouteTable::default(), EmbeddingRouteTable::default()),
            None => anyhow::bail!("reading '{}': routes file not found", config.routes_path),
        };

    let pricing = match read_optional_file(&config.pricing_path, "pricing file")? {
        Some(pricing_raw) => PricingTable::from_toml_str(&pricing_raw)
            .with_context(|| format!("parsing {}", config.pricing_path))?,
        None if allow_absent_base => PricingTable::default(),
        None => anyhow::bail!("reading '{}': pricing file not found", config.pricing_path),
    };

    let routes = base_routes.with_overlays(overlay.routes)?;
    let embed_routes = base_embed_routes.with_overlays(overlay.embed_routes)?;

    let (routes, embed_routes) = match config.provider_validation {
        ProviderValidation::Strict => (routes, embed_routes),
        ProviderValidation::Lenient => {
            let referenced: HashSet<String> = routes
                .referenced_providers()
                .union(&embed_routes.referenced_providers())
                .cloned()
                .collect();
            let unsatisfiable = unsatisfiable_providers(&config.env, &referenced);
            let drop: HashSet<String> = unsatisfiable
                .iter()
                .map(|u| u.provider().to_string())
                .collect();
            for u in &unsatisfiable {
                tracing::warn!(provider = %u.provider(), "dropping route legs: {u}");
            }
            let pruned = routes.without_providers(&drop);
            let pruned_embed = embed_routes.without_providers(&drop);
            if !drop.is_empty() {
                let mut v: Vec<&str> = drop.iter().map(String::as_str).collect();
                v.sort();
                tracing::warn!(
                    dropped_providers = ?v,
                    aliases_before = routes.aliases().len(),
                    aliases_after = pruned.aliases().len(),
                    embedding_aliases_before = embed_routes.aliases().len(),
                    embedding_aliases_after = pruned_embed.aliases().len(),
                    "lenient provider validation pruned the route table"
                );
            }
            (pruned, pruned_embed)
        }
    };

    let harnesses = match read_optional_file(&config.harnesses_path, "harnesses file")? {
        Some(harnesses_raw) => HarnessRouteTable::from_toml_str(&harnesses_raw, &routes)
            .with_context(|| format!("parsing {}", config.harnesses_path))?,
        None => HarnessRouteTable::default(),
    };

    let base_ai_task_types =
        match read_optional_file(&config.ai_task_types_path, "ai task types file")? {
            Some(raw) => AiTaskTypeTable::from_toml_str(&raw)
                .with_context(|| format!("parsing {}", config.ai_task_types_path))?,
            None => AiTaskTypeTable::default(),
        };
    let ai_task_types = base_ai_task_types.with_overlays(overlay.ai_task_types)?;

    let mut guardrails = match read_optional_file(&config.guardrails_path, "guardrails file")? {
        Some(raw) => Some(
            GuardrailsConfig::from_toml_str(&raw)
                .with_context(|| format!("parsing {}", config.guardrails_path))?,
        ),
        None => None,
    };
    if !overlay.guardrail_policies.is_empty() {
        let cfg = guardrails.get_or_insert_with(GuardrailsConfig::default);
        cfg.guardrails.extend(overlay.guardrail_policies);
    }

    let overlay_access_rules = if overlay.has_access_policy || !overlay.access_rules.is_empty() {
        Some(overlay.access_rules)
    } else {
        None
    };
    let access_policy = AccessPolicy::from_file_and_overlay(
        config.access_policy_mode,
        &config.access_policy_path,
        overlay_access_rules,
    )?;

    let extensions = ExtensionChain::load_with_env(
        config.extensions_mode,
        &config.extensions_path,
        &config.env,
    )?;

    let quota_overlay = (overlay.has_quota_policy || !overlay.quota_rules.is_empty())
        .then_some(overlay.quota_rules);
    let quota_policy =
        QuotaPolicy::from_file_and_overlay(config.quotas_mode, &config.quotas_path, quota_overlay)?;

    let mut mcp_map: BTreeMap<String, synapse_mcp::McpRegistration> = BTreeMap::new();
    if let Some(raw) = read_optional_file(&config.mcp_path, "mcp seed file")? {
        let parsed = synapse_mcp::parse_seed_toml_with_env(&raw, &config.env)
            .with_context(|| format!("parsing {}", config.mcp_path))?;
        for reg in synapse_mcp::build_seed_registrations(&parsed.mcp_servers) {
            mcp_map.insert(reg.name.clone(), reg);
        }
    }
    for (key, mut reg) in overlay.mcp_servers {
        anyhow::ensure!(
            synapse_mcp::is_valid_server_name(&reg.name),
            "invalid mcp server name {:?}",
            reg.name
        );
        anyhow::ensure!(
            key == reg.name,
            "mcp overlay key {key:?} does not match registration name {:?}",
            reg.name
        );
        reg.url = synapse_mcp::validate_upstream_url(&reg.url)
            .with_context(|| format!("invalid url for mcp server '{}'", reg.name))?;
        synapse_mcp::validate_outbound_headers(&reg.headers)
            .with_context(|| format!("invalid headers for mcp server '{}'", reg.name))?;
        reg.policy = normalize_policy_name(reg.policy);
        mcp_map.insert(key, reg);
    }

    let mut a2a_entries: BTreeMap<String, DeclarativeA2aEntry> = BTreeMap::new();
    if let Some(raw) = read_optional_file(&config.a2a_path, "a2a seed file")? {
        let parsed = synapse_a2a::parse_seed_toml(&raw)
            .with_context(|| format!("parsing {}", config.a2a_path))?;
        let mut seen_toml_ids = HashSet::with_capacity(parsed.a2a_agents.len());
        for agent in parsed.a2a_agents {
            anyhow::ensure!(
                seen_toml_ids.insert(agent.id.clone()),
                "duplicate a2a seed agent id {:?}",
                agent.id
            );
            let mut entry = DeclarativeA2aEntry::Seed(agent);
            validate_and_normalize_a2a_entry(&mut entry)?;
            a2a_entries.insert(entry.id().to_string(), entry);
        }
    }
    for (key, mut entry) in overlay.a2a_agents {
        let id = entry.id();
        anyhow::ensure!(
            key == id,
            "a2a overlay key {key:?} does not match entry id {id:?}"
        );
        validate_and_normalize_a2a_entry(&mut entry)?;
        a2a_entries.insert(key, entry);
    }

    validate_guardrails(
        config.guardrails_mode,
        &config.guardrails_path,
        guardrails.as_ref(),
        &routes,
        &embed_routes,
    )?;

    let a2a_policy_refs = a2a_entries
        .values()
        .filter_map(|entry| entry.policy().map(|p| (entry.id(), p)));
    validate_a2a_policy_refs(
        config.guardrails_mode,
        &config.guardrails_path,
        guardrails.as_ref(),
        a2a_policy_refs,
    )?;

    let mcp_policy_refs = mcp_map
        .values()
        .filter_map(|reg| reg.policy.as_deref().map(|p| (reg.name.as_str(), p)));
    validate_mcp_policy_refs(
        config.guardrails_mode,
        &config.guardrails_path,
        guardrails.as_ref(),
        mcp_policy_refs,
    )?;

    // Task 14 fix round: an `action = "approve"` scanner or an agent's own
    // `requiresApproval` with `SYNAPSE_TASKS_MODE` disabled is a guardrail
    // that silently does nothing at request time — fail this candidate
    // (boot, or any later hot-reload through this same path) outright
    // rather than let it through on a `warn!`.
    let a2a_requires_approval = a2a_entries
        .values()
        .map(|entry| (entry.id(), entry.requires_approval()));
    validate_approve_requires_tasks_enabled(
        config.tasks_mode,
        guardrails.as_ref(),
        a2a_requires_approval,
    )?;

    // Task 14 fix round, Critical 1: `Action::Approve` is consumed in
    // exactly one place (`a2a_proxy.rs`'s park decision) — the chat,
    // passthrough, embedding, and MCP lanes only ever read `masked` or an
    // `Err` verdict, never `approve_scanners`. `Policy` has no per-lane
    // scanner sets, so a policy shared across surfaces (commonly
    // `"default"`, the same name the A2A fallback uses) would otherwise
    // let `approve`-actioned content straight through on any non-A2A
    // surface naming it, with no gate and no error — only an `outcome=
    // "approve"` metric label. Fail this candidate, the same boot-vs-
    // request-time reasoning as the check just above.
    //
    // Fix round 2: uses `effective_policies()`, not `route_policies()` —
    // every one of `Gateway::guard_lane`'s callers (chat, embeddings,
    // MCP alike) resolves an *absent* `policy` field to `"default"` at
    // request time (`guard_lane` itself does `policy.unwrap_or("default")`
    // for chat/embeddings; `mcp_gateway.rs` resolves the same literal
    // fallback before ever calling it). `route_policies()`/the MCP
    // explicit-only filter_map below reported only routes/servers that
    // *name* a policy, so a policy named `"default"` with an approve
    // scanner — reachable from every policy-less route/server, the exact
    // common case the Critical was raised against — passed this check
    // undetected. `effective_policies()` resolves every alias the same
    // way the request path does, so an implicit `"default"` pairing is
    // checked identically to an explicit one.
    validate_approve_only_on_a2a(
        config,
        guardrails.as_ref(),
        routes.effective_policies(),
        embed_routes.effective_policies(),
        mcp_map.values().map(|reg| {
            (
                reg.name.as_str(),
                reg.policy.as_deref().unwrap_or("default"),
            )
        }),
    )?;

    // Task 15 (the user's own binding ruling, spec §5.5): the admin
    // router's `POST /internal/tasks/{id}/approve` route inherits
    // authentication only when `SYNAPSE_ADMIN_ADDR=shared` — a dedicated
    // admin listener serves it with no auth layer at all (see
    // `validate_approval_gate_requires_shared_admin`'s own docs). Same
    // boot-vs-request-time reasoning as the two checks above; ordered
    // after both so a *more specific* approve misconfiguration (wrong
    // tasks mode, or an approve-actioned policy reachable from a non-A2A
    // surface) is still the error an operator sees first, rather than
    // this comparatively generic one masking it.
    validate_approval_gate_requires_shared_admin(
        config.tasks_mode,
        guardrails.as_ref(),
        a2a_entries
            .values()
            .map(|entry| (entry.id(), entry.requires_approval())),
        &config.admin_addr,
    )?;

    let catalog = Catalog::rebuild_preserving(
        prev_snap.map(|s| s.catalog().as_ref()),
        &config.env,
        &routes.referenced_providers(),
        config.request_timeout,
        metrics,
    )?;

    let embedders = build_embedders(
        prev_snap.map(GatewaySnapshot::embedders),
        &config.env,
        &embed_routes.referenced_providers(),
        vertex_location,
        config.request_timeout,
        fallback_vertex_auth,
    )?;

    let mcp_registrations = mcp_map.into_values().collect();

    Ok(ParsedCandidateInputs {
        routes,
        embed_routes,
        embedders,
        catalog,
        pricing,
        guardrails,
        ai_task_types,
        harnesses,
        access_policy,
        extensions,
        quota_policy,
        mcp_registrations,
        a2a_entries,
    })
}

fn build_embedders(
    existing: Option<&HashMap<String, Arc<dyn EmbeddingProvider>>>,
    env: &HashMap<String, String>,
    referenced: &HashSet<String>,
    vertex_location: &str,
    request_timeout: Duration,
    fallback_vertex_auth: &Arc<VertexAuth>,
) -> anyhow::Result<HashMap<String, Arc<dyn EmbeddingProvider>>> {
    let mut embedders: HashMap<String, Arc<dyn EmbeddingProvider>> =
        HashMap::with_capacity(referenced.len());
    for id in referenced {
        if let Some(existing_embedder) = existing.and_then(|map| map.get(id)) {
            embedders.insert(id.clone(), Arc::clone(existing_embedder));
            continue;
        }
        let embedder: Arc<dyn EmbeddingProvider> = match id.as_str() {
            "vertex" => {
                let project = vertex_project_from_env(env).ok_or_else(|| {
                    anyhow::anyhow!(
                        "embedding alias references provider 'vertex' but VERTEX_PROJECT_ID and VERTEX_PROJECT are unset"
                    )
                })?;
                Arc::new(VertexEmbedder::new(
                    Arc::clone(fallback_vertex_auth),
                    project,
                    vertex_location.to_string(),
                    request_timeout,
                ))
            }
            "openai" => {
                let api_key = env
                    .get("OPENAI_API_KEY")
                    .filter(|s| !s.trim().is_empty())
                    .cloned()
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "embedding alias references provider 'openai' but OPENAI_API_KEY is unset"
                        )
                    })?;
                let base_url = env
                    .get("OPENAI_BASE_URL")
                    .filter(|s| !s.trim().is_empty())
                    .cloned()
                    .unwrap_or_else(|| "https://api.openai.com/v1".to_string());
                Arc::new(OpenAiEmbedder::new(base_url, api_key, request_timeout))
            }
            other => anyhow::bail!("embedding provider '{other}' not supported"),
        };
        embedders.insert(id.clone(), embedder);
    }
    Ok(embedders)
}

fn validate_and_normalize_a2a_entry(entry: &mut DeclarativeA2aEntry) -> anyhow::Result<()> {
    let id = entry.id().to_string();
    anyhow::ensure!(
        synapse_a2a::is_valid_agent_id(&id),
        "invalid a2a agent id {id:?}"
    );
    match entry {
        DeclarativeA2aEntry::Seed(seed) => {
            seed.endpoint_url = synapse_mcp::validate_upstream_url(&seed.endpoint_url)
                .with_context(|| format!("invalid endpoint_url for a2a agent '{id}'"))?;
            seed.card_url = synapse_mcp::validate_upstream_url(&seed.card_url)
                .with_context(|| format!("invalid card_url for a2a agent '{id}'"))?;
            seed.policy = normalize_policy_name(seed.policy.take());
        }
        DeclarativeA2aEntry::Inline(reg) => {
            reg.endpoint_url = synapse_mcp::validate_upstream_url(&reg.endpoint_url)
                .with_context(|| format!("invalid endpoint_url for a2a agent '{id}'"))?;
            if reg.card_url.trim().is_empty() {
                let synthesized = format!(
                    "{}/.well-known/agent.json",
                    reg.endpoint_url.trim_end_matches('/')
                );
                reg.card_url = synapse_mcp::validate_upstream_url(&synthesized)
                    .with_context(|| format!("invalid card_url for a2a agent '{id}'"))?;
            } else {
                reg.card_url = synapse_mcp::validate_upstream_url(&reg.card_url)
                    .with_context(|| format!("invalid card_url for a2a agent '{id}'"))?;
            }
            anyhow::ensure!(
                reg.card.is_object(),
                "invalid inline card for a2a agent '{id}': expected a JSON object"
            );
            reg.policy = normalize_policy_name(reg.policy.take());
        }
    }
    Ok(())
}

async fn resolve_declarative_a2a(
    entries: impl IntoIterator<Item = DeclarativeA2aEntry>,
    client: &reqwest::Client,
    fail_on_card_fetch_error: bool,
) -> anyhow::Result<Vec<synapse_a2a::A2aRegistration>> {
    let entries_vec: Vec<DeclarativeA2aEntry> = entries.into_iter().collect();
    let mut seen_ids = HashSet::with_capacity(entries_vec.len());
    let mut registrations = Vec::with_capacity(entries_vec.len());

    for mut entry in entries_vec {
        validate_and_normalize_a2a_entry(&mut entry)?;
        let id = entry.id().to_string();
        anyhow::ensure!(seen_ids.insert(id.clone()), "duplicate a2a agent id {id:?}");
        match entry {
            DeclarativeA2aEntry::Inline(reg) => {
                registrations.push(reg);
            }
            DeclarativeA2aEntry::Seed(seed) => {
                match synapse_a2a::build_seed_registrations(std::slice::from_ref(&seed), client)
                    .await
                {
                    Ok(built) => {
                        for reg in built {
                            if !reg.card.is_object() {
                                let card_err = anyhow::anyhow!(
                                    "invalid fetched card for a2a agent '{}': expected a JSON object",
                                    reg.id
                                );
                                if fail_on_card_fetch_error {
                                    return Err(card_err);
                                }
                                tracing::warn!(
                                    id = %reg.id,
                                    error = %card_err,
                                    "skipping a2a seed agent at startup: invalid agent card"
                                );
                                continue;
                            }
                            registrations.push(reg);
                        }
                    }
                    Err(err) if fail_on_card_fetch_error => return Err(err),
                    Err(err) => {
                        tracing::warn!(
                            id = %seed.id,
                            card_url = %seed.card_url,
                            error = %err,
                            "skipping a2a seed agent at startup: card fetch failed after retries"
                        );
                    }
                }
            }
        }
    }
    Ok(registrations)
}

/// Admin router mounting `POST /internal/reload` and `GET /internal/reload/status`.
pub fn reload_admin_router(coordinator: Arc<ReloadCoordinator>) -> Router {
    Router::new()
        .route("/internal/reload", post(post_reload))
        .route("/internal/reload/status", get(get_reload_status))
        .with_state(coordinator)
}

async fn post_reload(State(coordinator): State<Arc<ReloadCoordinator>>) -> Response {
    match coordinator.reload(ReloadTrigger::Http).await {
        Ok(summary) => (StatusCode::OK, Json(summary)).into_response(),
        Err(err) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(serde_json::json!({
                "error": {
                    "message": err.message,
                    "type": "invalid_config",
                    "revision": err.revision,
                }
            })),
        )
            .into_response(),
    }
}

async fn get_reload_status(State(coordinator): State<Arc<ReloadCoordinator>>) -> Response {
    let summary = coordinator.status().await;
    (StatusCode::OK, Json(summary)).into_response()
}

fn push_len_prefixed(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(bytes);
}

/// Compute a deterministic, length-prefixed fingerprint over all 10 reloadable
/// configuration file paths (`routes`, `pricing`, `harnesses`, `ai_task_types`,
/// `guardrails`, `a2a`, `mcp`, `access_policy`, `extensions`, `quotas`), distinguishing
/// `truly_absent`, `present(bytes)`, and `io_error(kind, msg)`.
///
/// Follows symlinks via `std::fs::read` so Kubernetes ConfigMap `..data` atomic
/// directory symlink swaps change the fingerprint immediately.
pub fn compute_files_fingerprint(config: &Config) -> Vec<u8> {
    let paths = [
        &config.routes_path,
        &config.pricing_path,
        &config.harnesses_path,
        &config.ai_task_types_path,
        &config.guardrails_path,
        &config.a2a_path,
        &config.mcp_path,
        &config.access_policy_path,
        &config.extensions_path,
        &config.quotas_path,
    ];

    let mut out = Vec::with_capacity(512);
    for (idx, path_str) in paths.into_iter().enumerate() {
        out.push(idx as u8);
        push_len_prefixed(&mut out, path_str.as_bytes());
        let p = Path::new(path_str);
        match std::fs::read(p) {
            Ok(bytes) => {
                out.push(1);
                push_len_prefixed(&mut out, &bytes);
            }
            Err(err) if is_truly_absent(p, &err) => {
                out.push(0);
            }
            Err(err) => {
                out.push(2);
                let kind = format!("{:?}", err.kind());
                let msg = err.to_string();
                push_len_prefixed(&mut out, kind.as_bytes());
                push_len_prefixed(&mut out, msg.as_bytes());
            }
        }
    }
    out
}

/// Spawn a background task polling [`compute_files_fingerprint`] every `interval`
/// (clamped to `>= 25ms`) and triggering [`ReloadTrigger::Watch`] whenever the
/// fingerprint changes. Exits cleanly when `shutdown_rx` signals `true` or drops.
pub fn spawn_file_watcher(
    coordinator: Arc<ReloadCoordinator>,
    interval: Duration,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let effective_interval = interval.max(MIN_WATCH_INTERVAL);
    let mut last_fp = compute_files_fingerprint(coordinator.config());

    tokio::spawn(async move {
        if *shutdown_rx.borrow_and_update() {
            return;
        }
        let mut ticker = tokio::time::interval(effective_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;

        loop {
            tokio::select! {
                biased;
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow_and_update() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    let cfg = coordinator.config().clone();
                    let Ok(next_fp) = tokio::task::spawn_blocking(move || compute_files_fingerprint(&cfg)).await else {
                        continue;
                    };
                    if next_fp != last_fp {
                        last_fp = next_fp;
                        let _ = coordinator.reload(ReloadTrigger::Watch).await;
                    }
                }
            }
        }
    })
}

/// Spawn a Unix `SIGHUP` signal listener that triggers [`ReloadTrigger::Sighup`]
/// on each hangup signal and exits cleanly when `shutdown_rx` signals `true`.
#[cfg(unix)]
pub fn spawn_sighup_listener(
    coordinator: Arc<ReloadCoordinator>,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut sig = signal(SignalKind::hangup()).context("installing SIGHUP signal handler")?;

    Ok(tokio::spawn(async move {
        if *shutdown_rx.borrow_and_update() {
            return;
        }
        loop {
            tokio::select! {
                biased;
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow_and_update() {
                        break;
                    }
                }
                maybe_sig = sig.recv() => {
                    if maybe_sig.is_none() {
                        break;
                    }
                    let _ = coordinator.reload(ReloadTrigger::Sighup).await;
                }
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tempfile::TempDir;
    use tower::ServiceExt;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use crate::auth::GatewayAuth;
    use crate::ledger::{InMemoryLedger, LedgerStore};
    use crate::server::apps_with_reload;
    use crate::telemetry::{scrape, test_metrics};

    fn test_ledger() -> LedgerHandle {
        LedgerHandle::spawn(
            Arc::new(InMemoryLedger::default()) as Arc<dyn LedgerStore>,
            64,
        )
    }

    fn base_config(dir: &Path, extra_env: &[(&str, &str)]) -> Config {
        let mut env = HashMap::from([
            ("DASHSCOPE_API_KEY".to_string(), "sk-qwen".to_string()),
            ("OPENAI_API_KEY".to_string(), "sk-openai".to_string()),
            ("TYPESAFE_API_KEY".to_string(), "sk-jev".to_string()),
            ("ERP_TOKEN".to_string(), "erp-tok-v1".to_string()),
            (
                "SYNAPSE_ROUTES_PATH".to_string(),
                dir.join("routes.toml").display().to_string(),
            ),
            (
                "SYNAPSE_PRICING_PATH".to_string(),
                dir.join("pricing.toml").display().to_string(),
            ),
            (
                "SYNAPSE_HARNESSES_PATH".to_string(),
                dir.join("harnesses.toml").display().to_string(),
            ),
            (
                "SYNAPSE_AI_TASK_TYPES_PATH".to_string(),
                dir.join("ai_task_types.toml").display().to_string(),
            ),
            (
                "SYNAPSE_GUARDRAILS_PATH".to_string(),
                dir.join("guardrails.toml").display().to_string(),
            ),
            (
                "SYNAPSE_A2A_PATH".to_string(),
                dir.join("a2a.toml").display().to_string(),
            ),
            (
                "SYNAPSE_MCP_PATH".to_string(),
                dir.join("mcp.toml").display().to_string(),
            ),
            (
                "SYNAPSE_ACCESS_POLICY_PATH".to_string(),
                dir.join("access_policy.toml").display().to_string(),
            ),
            (
                "SYNAPSE_EXTENSIONS_PATH".to_string(),
                dir.join("extensions.toml").display().to_string(),
            ),
            (
                "SYNAPSE_QUOTAS_PATH".to_string(),
                dir.join("quotas.toml").display().to_string(),
            ),
        ]);
        for (k, v) in extra_env {
            env.insert((*k).to_string(), (*v).to_string());
        }
        Config::from_env_map(&env).unwrap()
    }

    fn agent_card(name: &str, url: &str) -> serde_json::Value {
        serde_json::json!({
            "name": name,
            "description": "Peer agent",
            "url": url,
            "version": "1.0.0",
            "skills": []
        })
    }

    async fn send_json(
        app: &Router,
        method_str: &str,
        uri: &str,
    ) -> (StatusCode, serde_json::Value) {
        let req = Request::builder()
            .method(method_str)
            .uri(uri)
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let json = serde_json::from_slice(&bytes).unwrap_or_else(|_| serde_json::json!(null));
        (status, json)
    }

    #[test]
    fn reload_trigger_labels_match_metrics_contract() {
        assert_eq!(ReloadTrigger::Startup.as_str(), "startup");
        assert_eq!(ReloadTrigger::Http.as_str(), "http");
        assert_eq!(ReloadTrigger::Watch.as_str(), "watch");
        assert_eq!(ReloadTrigger::Sighup.as_str(), "sighup");
        assert_eq!(ReloadTrigger::K8s.as_str(), "k8s");
    }

    #[tokio::test]
    async fn bootstrap_and_http_reload_updates_all_tables_preserves_runtime_and_reuses_catalog_arcs(
    ) {
        let dir = TempDir::new().unwrap();
        let card_srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ghg/card.json"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(agent_card("GHG v1", "http://ghg-v1/a2a")),
            )
            .mount(&card_srv)
            .await;
        Mock::given(method("GET"))
            .and(path("/stale/card.json"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(agent_card("Stale", "http://stale/a2a")),
            )
            .mount(&card_srv)
            .await;
        Mock::given(method("GET"))
            .and(path("/ghg-v2/card.json"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(agent_card("GHG v2", "http://ghg-v2/a2a")),
            )
            .mount(&card_srv)
            .await;

        std::fs::write(
            dir.path().join("routes.toml"),
            r#"
[routes."fast"]
policy = "default"
legs = [{ provider = "qwen", model = "qwen-max" }]

[embeddings."embed-default"]
dimensions = 1536
policy = "default"
legs = [{ provider = "openai", model = "text-embedding-3-small" }]
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("pricing.toml"),
            r#"
["qwen:qwen-max"]
input = 1.0
output = 2.0
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("harnesses.toml"),
            r#"
[bases.pi]
label = "Pi"
wire = ["openai_chat"]

[harnesses."h1"]
name = "Harness 1"
base = "pi"
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("ai_task_types.toml"),
            r#"
conversation = ["fast"]
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("guardrails.toml"),
            r#"
[guardrails.default]
scanners = ["secrets"]
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("access_policy.toml"),
            r#"
[[rules]]
name = "allow-erp"
tenants = ["acme"]
mcp = [{ server = "erp", tools = ["get_*"] }]
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("extensions.toml"),
            r#"
[[extensions]]
name = "ext-one"
url = "http://127.0.0.1:9999/check"
surfaces = ["model"]
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("mcp.toml"),
            r#"
[[mcp_servers]]
name = "erp"
url = "http://erp-v1.internal/mcp"
policy = "default"
headers = { Authorization = "Bearer ${ERP_TOKEN}" }

[[mcp_servers]]
name = "legacy-crm"
url = "http://crm.internal/mcp"
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("a2a.toml"),
            format!(
                r#"
[[a2a_agents]]
id = "ghg"
name = "GHG v1"
description = "d"
endpoint_url = "http://ghg-v1/a2a"
card_url = "{}/ghg/card.json"
policy = "default"

[[a2a_agents]]
id = "stale-agent"
name = "Stale"
description = "d"
endpoint_url = "http://stale/a2a"
card_url = "{}/stale/card.json"
"#,
                card_srv.uri(),
                card_srv.uri()
            ),
        )
        .unwrap();

        let (metrics, exporter) = test_metrics();
        let config = base_config(dir.path(), &[]);
        let coordinator = ReloadCoordinator::bootstrap(config, test_ledger(), metrics, None)
            .await
            .unwrap();

        assert_eq!(coordinator.gateway().revision(), 1);
        let snap1 = coordinator.gateway().snapshot();
        let qwen_arc_v1 = Arc::clone(snap1.catalog().get("qwen").unwrap());
        let openai_embed_v1 = Arc::clone(snap1.embedders().get("openai").unwrap());
        assert_eq!(
            snap1.pricing().cost_usd("qwen", "qwen-max", 1_000_000, 0),
            1.0
        );
        assert_eq!(snap1.ai_task_types().resolve("fast"), "conversation");

        // Trip qwen's circuit breaker before reload to verify open state survives!
        for _ in 0..5 {
            qwen_arc_v1.breaker.record(&Err::<(), _>("503"));
        }
        assert!(qwen_arc_v1.breaker.guard().is_err());

        // Register runtime MCP and A2A entries that must survive declarative reload.
        coordinator.mcp_registry().register(
            "runtime-mcp".into(),
            "http://runtime-mcp.internal/mcp".into(),
            None,
        );
        assert!(coordinator
            .a2a_registry()
            .try_register(synapse_a2a::A2aRegistration {
                id: "runtime-a2a".into(),
                name: "Runtime A2A".into(),
                description: "d".into(),
                endpoint_url: "http://runtime-a2a/a2a".into(),
                card_url: "http://runtime-a2a/card.json".into(),
                tags: vec![],
                card: agent_card("Runtime A2A", "http://runtime-a2a/a2a"),
                ttl: None,
                policy: None,
                requires_approval: false,
            }));

        let (api_app, admin_opt) = apps_with_reload(
            coordinator.gateway().clone(),
            coordinator.a2a_registry().clone(),
            coordinator.mcp_registry().clone(),
            Some(coordinator.clone()),
            false,
            GatewayAuth::disabled(),
        );
        let admin_app = admin_opt.unwrap();

        // Admin route is isolated from public API when shared_admin = false.
        let (pub_status, _) = send_json(&api_app, "GET", "/internal/reload/status").await;
        assert_eq!(pub_status, StatusCode::NOT_FOUND);

        let (st_code, st_body) = send_json(&admin_app, "GET", "/internal/reload/status").await;
        assert_eq!(st_code, StatusCode::OK);
        assert_eq!(st_body["status"], "ok");
        assert_eq!(st_body["revision"], 1);
        assert_eq!(st_body["routes"], 1);
        assert_eq!(st_body["embedding_routes"], 1);
        assert_eq!(st_body["harnesses"], 1);
        assert_eq!(st_body["guardrail_policies"], 1);
        assert_eq!(st_body["access_rules"], 1);
        assert_eq!(st_body["extensions"], 1);
        assert_eq!(st_body["quota_rules"], 0);
        assert_eq!(st_body["mcp_servers"], 3); // 2 declarative + 1 runtime
        assert_eq!(st_body["a2a_agents"], 3); // 2 declarative + 1 runtime
        assert!(st_body.get("last_error").is_none());

        // Update all 10 config files on disk (including adding ModelArmor when startup had none
        // and VERTEX_PROJECT_ID was unset!).
        std::fs::write(
            dir.path().join("routes.toml"),
            r#"
[routes."fast"]
policy = "default"
legs = [{ provider = "qwen", model = "qwen-max" }]

[routes."new-model"]
policy = "ma_pol"
legs = [{ provider = "openai", model = "gpt-4o-mini" }]

[embeddings."embed-default"]
dimensions = 1536
policy = "default"
legs = [{ provider = "openai", model = "text-embedding-3-small" }]
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("pricing.toml"),
            r#"
["qwen:qwen-max"]
input = 3.5
output = 7.0
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("harnesses.toml"),
            r#"
[bases.pi]
label = "Pi"
wire = ["openai_chat"]

[harnesses."h1"]
name = "Harness 1"
base = "pi"

[harnesses."h2"]
name = "Harness 2"
base = "pi"
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("ai_task_types.toml"),
            r#"
coding = ["fast", "new-model"]
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("guardrails.toml"),
            r#"
[guardrails.default]
scanners = ["secrets"]

[guardrails.ma_pol]
scanners = ["prompt_injection"]
[guardrails.ma_pol.model_armor]
template = "projects/test-proj/locations/us-central1/templates/t1"
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("access_policy.toml"),
            r#"
[[rules]]
name = "allow-erp"
tenants = ["acme"]
mcp = [{ server = "erp", tools = ["*"] }]

[[rules]]
name = "allow-ghg"
tenants = ["acme"]
a2a_agents = ["ghg"]
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("extensions.toml"),
            r#"
[[extensions]]
name = "ext-one"
url = "http://127.0.0.1:9999/check"
surfaces = ["model"]

[[extensions]]
name = "ext-two"
url = "http://127.0.0.1:9998/check"
surfaces = ["mcp", "a2a"]
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("quotas.toml"),
            r#"
[[quotas]]
name = "tenant-std"
scope_by = "tenant"
requests_per_minute = 120
daily_usd = 50.0
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("mcp.toml"),
            r#"
[[mcp_servers]]
name = "erp"
url = "http://erp-v2.internal/mcp"
policy = "ma_pol"
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("a2a.toml"),
            format!(
                r#"
[[a2a_agents]]
id = "ghg"
name = "GHG v2"
description = "d2"
endpoint_url = "http://ghg-v2/a2a"
card_url = "{}/ghg-v2/card.json"
policy = "ma_pol"
"#,
                card_srv.uri()
            ),
        )
        .unwrap();

        let (reload_status, reload_json) = send_json(&admin_app, "POST", "/internal/reload").await;
        assert_eq!(reload_status, StatusCode::OK, "{reload_json}");
        assert_eq!(reload_json["status"], "reloaded");
        assert_eq!(reload_json["revision"], 2);
        assert_eq!(reload_json["routes"], 2);
        assert_eq!(reload_json["embedding_routes"], 1);
        assert_eq!(reload_json["harnesses"], 2);
        assert_eq!(reload_json["guardrail_policies"], 2);
        assert_eq!(reload_json["access_rules"], 2);
        assert_eq!(reload_json["extensions"], 2);
        assert_eq!(reload_json["quota_rules"], 1);
        assert_eq!(reload_json["mcp_servers"], 2); // erp + runtime-mcp (legacy-crm pruned!)
        assert_eq!(reload_json["a2a_agents"], 2); // ghg + runtime-a2a (stale-agent pruned!)
        assert!(reload_json.get("last_error").is_none());

        // Verify live gateway snapshot, reused provider Arc + circuit breaker, and registries.
        assert_eq!(
            coordinator.gateway().model_aliases(),
            vec!["fast".to_string(), "new-model".to_string()]
        );
        let snap2 = coordinator.gateway().snapshot();
        let qwen_arc_v2 = snap2.catalog().get("qwen").unwrap();
        assert!(Arc::ptr_eq(&qwen_arc_v1, qwen_arc_v2));
        assert!(qwen_arc_v2.breaker.guard().is_err());
        assert!(snap2.catalog().get("openai").is_some());
        assert!(Arc::ptr_eq(
            &openai_embed_v1,
            snap2.embedders().get("openai").unwrap()
        ));
        assert_eq!(
            snap2.pricing().cost_usd("qwen", "qwen-max", 1_000_000, 0),
            3.5
        );
        assert_eq!(snap2.ai_task_types().resolve("new-model"), "coding");

        // Snapshot 1 pinned before reload remains completely isolated!
        assert_eq!(snap1.routes().aliases(), vec!["fast".to_string()]);
        assert_eq!(
            snap1.pricing().cost_usd("qwen", "qwen-max", 1_000_000, 0),
            1.0
        );

        // Declarative MCP/A2A entries updated & pruned; runtime entries untouched!
        assert_eq!(
            coordinator.mcp_registry().get("erp").unwrap().url,
            "http://erp-v2.internal/mcp"
        );
        assert!(coordinator.mcp_registry().get("legacy-crm").is_none());
        assert!(coordinator.mcp_registry().get("runtime-mcp").is_some());

        assert_eq!(
            coordinator
                .a2a_registry()
                .resolve("ghg")
                .unwrap()
                .endpoint_url,
            "http://ghg-v2/a2a"
        );
        assert!(coordinator.a2a_registry().resolve("stale-agent").is_none());
        assert!(coordinator.a2a_registry().resolve("runtime-a2a").is_some());

        let metrics_text = scrape(&exporter);
        assert!(
            metrics_text
                .contains(r#"synapse_config_reloads_total{outcome="ok",trigger="startup"} 1"#),
            "{metrics_text}"
        );
        assert!(
            metrics_text.contains(r#"synapse_config_reloads_total{outcome="ok",trigger="http"} 1"#),
            "{metrics_text}"
        );
        assert!(
            metrics_text.contains("synapse_config_revision 2"),
            "{metrics_text}"
        );
    }

    #[tokio::test]
    async fn reload_rolls_back_all_or_nothing_on_errors_and_clears_last_error_on_recovery() {
        let dir = TempDir::new().unwrap();
        let card_srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ok/card.json"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(agent_card("OK", "http://ok/a2a")),
            )
            .mount(&card_srv)
            .await;
        Mock::given(method("GET"))
            .and(path("/missing/card.json"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&card_srv)
            .await;

        let valid_routes = r#"
[routes."fast"]
policy = "strict"
legs = [{ provider = "qwen", model = "qwen-max" }]
"#;
        let valid_pricing = r#"
["qwen:qwen-max"]
input = 1.0
output = 2.0
"#;
        let valid_guardrails = r#"
[guardrails.strict]
scanners = ["secrets"]
"#;
        let valid_mcp = r#"
[[mcp_servers]]
name = "erp"
url = "http://erp-v1.internal/mcp"
policy = "strict"
"#;
        let valid_a2a = format!(
            r#"
[[a2a_agents]]
id = "ok-agent"
name = "OK"
description = "d"
endpoint_url = "http://ok/a2a"
card_url = "{}/ok/card.json"
policy = "strict"
"#,
            card_srv.uri()
        );

        std::fs::write(dir.path().join("routes.toml"), valid_routes).unwrap();
        std::fs::write(dir.path().join("pricing.toml"), valid_pricing).unwrap();
        std::fs::write(dir.path().join("guardrails.toml"), valid_guardrails).unwrap();
        std::fs::write(dir.path().join("mcp.toml"), valid_mcp).unwrap();
        std::fs::write(dir.path().join("a2a.toml"), &valid_a2a).unwrap();

        let (metrics, exporter) = test_metrics();
        let coordinator = ReloadCoordinator::bootstrap(
            base_config(dir.path(), &[]),
            test_ledger(),
            metrics,
            None,
        )
        .await
        .unwrap();
        let admin_app = reload_admin_router(coordinator.clone());

        // 1. Broken TOML syntax in routes.toml -> 422
        std::fs::write(dir.path().join("routes.toml"), "[routes.\"broken\"\n").unwrap();
        let (code, body) = send_json(&admin_app, "POST", "/internal/reload").await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert_eq!(body["error"]["type"], "invalid_config");
        assert_eq!(body["error"]["revision"], 1);
        assert_eq!(coordinator.gateway().revision(), 1);

        // 2. Dangling guardrail policy ref in routes.toml -> 422
        std::fs::write(
            dir.path().join("routes.toml"),
            r#"
[routes."fast"]
policy = "ghost"
legs = [{ provider = "qwen", model = "qwen-max" }]
"#,
        )
        .unwrap();
        let (code, body) = send_json(&admin_app, "POST", "/internal/reload").await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("ghost"));
        std::fs::write(dir.path().join("routes.toml"), valid_routes).unwrap();

        // 3. Dangling guardrail policy ref in mcp.toml -> 422
        std::fs::write(
            dir.path().join("mcp.toml"),
            r#"
[[mcp_servers]]
name = "erp"
url = "http://erp-v1.internal/mcp"
policy = "ghost_mcp"
"#,
        )
        .unwrap();
        let (code, body) = send_json(&admin_app, "POST", "/internal/reload").await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("ghost_mcp"));
        std::fs::write(dir.path().join("mcp.toml"), valid_mcp).unwrap();

        // 4. Dangling guardrail policy ref in a2a.toml -> 422
        std::fs::write(
            dir.path().join("a2a.toml"),
            format!(
                r#"
[[a2a_agents]]
id = "ok-agent"
name = "OK"
description = "d"
endpoint_url = "http://ok/a2a"
card_url = "{}/ok/card.json"
policy = "ghost_a2a"
"#,
                card_srv.uri()
            ),
        )
        .unwrap();
        let (code, body) = send_json(&admin_app, "POST", "/internal/reload").await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("ghost_a2a"));
        std::fs::write(dir.path().join("a2a.toml"), &valid_a2a).unwrap();

        // 5. Broken symlink on an optional file (extensions.toml -> dangling target) -> 422
        #[cfg(unix)]
        {
            let ext_link = dir.path().join("extensions.toml");
            std::os::unix::fs::symlink(dir.path().join("nonexistent-target.toml"), &ext_link)
                .unwrap();
            let (code, body) = send_json(&admin_app, "POST", "/internal/reload").await;
            assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
            assert!(body["error"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("extensions.toml"));
            std::fs::remove_file(&ext_link).unwrap();
        }

        // 6. Unreachable / 404 A2A card_url combined with valid routes.toml + mcp.toml edits:
        //    neither routes nor mcp_registry may mutate when A2A card resolution fails!
        std::fs::write(
            dir.path().join("routes.toml"),
            r#"
[routes."fast"]
policy = "strict"
legs = [{ provider = "qwen", model = "qwen-max" }]

[routes."should-not-commit"]
policy = "strict"
legs = [{ provider = "qwen", model = "qwen-plus" }]
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("mcp.toml"),
            r#"
[[mcp_servers]]
name = "erp"
url = "http://should-not-commit.internal/mcp"
policy = "strict"
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("a2a.toml"),
            format!(
                r#"
[[a2a_agents]]
id = "broken-card"
name = "Broken"
description = "d"
endpoint_url = "http://broken/a2a"
card_url = "{}/missing/card.json"
policy = "strict"
"#,
                card_srv.uri()
            ),
        )
        .unwrap();

        let (code, body) = send_json(&admin_app, "POST", "/internal/reload").await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("broken-card"));

        // Verify zero partial mutation across Gateway, McpRegistry, and A2A!
        assert_eq!(coordinator.gateway().revision(), 1);
        assert_eq!(
            coordinator.gateway().model_aliases(),
            vec!["fast".to_string()]
        );
        assert_eq!(
            coordinator.mcp_registry().get("erp").unwrap().url,
            "http://erp-v1.internal/mcp"
        );
        assert!(coordinator.a2a_registry().resolve("ok-agent").is_some());
        assert!(coordinator.a2a_registry().resolve("broken-card").is_none());

        // GET /internal/reload/status surfaces last_error while keeping revision == 1.
        let (st_code, st_body) = send_json(&admin_app, "GET", "/internal/reload/status").await;
        assert_eq!(st_code, StatusCode::OK);
        assert_eq!(st_body["revision"], 1);
        assert!(st_body["last_error"]
            .as_str()
            .unwrap_or_default()
            .contains("broken-card"));

        // Restore valid files and verify reload succeeds (revision == 2) and clears last_error!
        std::fs::write(dir.path().join("a2a.toml"), &valid_a2a).unwrap();
        let (ok_code, ok_body) = send_json(&admin_app, "POST", "/internal/reload").await;
        assert_eq!(ok_code, StatusCode::OK, "{ok_body}");
        assert_eq!(ok_body["revision"], 2);
        assert_eq!(
            coordinator.gateway().model_aliases(),
            vec!["fast".to_string(), "should-not-commit".to_string()]
        );
        assert_eq!(
            coordinator.mcp_registry().get("erp").unwrap().url,
            "http://should-not-commit.internal/mcp"
        );

        let (_, status_after) = send_json(&admin_app, "GET", "/internal/reload/status").await;
        assert_eq!(status_after["revision"], 2);
        assert!(status_after.get("last_error").is_none());

        let metrics_text = scrape(&exporter);
        assert!(
            metrics_text
                .contains(r#"synapse_config_reloads_total{outcome="error",trigger="http"}"#),
            "{metrics_text}"
        );
    }

    struct MockOverlaySource {
        state: Mutex<ConfigOverlay>,
    }

    impl OverlaySource for MockOverlaySource {
        fn build_overlay(&self, _env: &HashMap<String, String>) -> anyhow::Result<ConfigOverlay> {
            Ok(self.state.lock().unwrap().clone())
        }
    }

    #[tokio::test]
    async fn config_overlay_seam_works_without_base_files_and_required_without_overlay() {
        let empty_dir = TempDir::new().unwrap();

        // Without overlay or k8s_watch, missing routes.toml fails fast at bootstrap.
        let err = ReloadCoordinator::bootstrap(
            base_config(empty_dir.path(), &[]),
            test_ledger(),
            GatewayMetrics::noop(),
            None,
        )
        .await
        .err()
        .expect("missing routes.toml must fail when overlay is None and k8s_watch is false");
        assert!(err.to_string().contains("routes"));

        // With an OverlaySource, genuinely absent routes.toml / pricing.toml default to empty
        // and CRD overlays populate all surfaces cleanly!
        let mut initial_overlay = ConfigOverlay::default();
        initial_overlay.guardrail_policies.insert(
            "crd-strict".into(),
            serde_json::from_value(serde_json::json!({
                "mode": "block",
                "scanners": ["secrets"]
            }))
            .unwrap(),
        );
        initial_overlay.routes.insert(
            "crd-chat".into(),
            RouteEntry {
                legs: Some(vec![crate::routing::table::ChainLeg {
                    provider: "qwen".into(),
                    model: "qwen-max".into(),
                    ..Default::default()
                }]),
                policy: Some("crd-strict".into()),
                ..Default::default()
            },
        );
        initial_overlay.embed_routes.insert(
            "crd-embed".into(),
            EmbeddingEntry {
                dimensions: 768,
                legs: vec![crate::routing::table::ChainLeg {
                    provider: "openai".into(),
                    model: "text-embedding-3-small".into(),
                    ..Default::default()
                }],
                policy: Some("crd-strict".into()),
            },
        );
        initial_overlay
            .ai_task_types
            .insert("crd-chat".into(), "agent".into());
        initial_overlay.access_rules.push(AccessRuleConfig {
            name: Some("allow-crd".into()),
            tenants: Some(vec!["acme".into()]),
            a2a_agents: Some(vec!["inline-agent".into()]),
            ..Default::default()
        });
        initial_overlay.mcp_servers.insert(
            "crd-mcp".into(),
            synapse_mcp::McpRegistration {
                name: "crd-mcp".into(),
                url: "https://crd-mcp.internal/mcp".into(),
                ttl: None,
                policy: Some("crd-strict".into()),
                headers: HashMap::new(),
            },
        );
        initial_overlay.a2a_agents.insert(
            "inline-agent".into(),
            DeclarativeA2aEntry::Inline(synapse_a2a::A2aRegistration {
                id: "inline-agent".into(),
                name: "Inline Agent".into(),
                description: "CRD inline card".into(),
                endpoint_url: "https://inline-agent.internal/a2a".into(),
                card_url: "https://inline-agent.internal/.well-known/agent.json".into(),
                tags: vec!["k8s".into()],
                card: agent_card("Inline Agent", "https://inline-agent.internal/a2a"),
                ttl: None,
                policy: Some("crd-strict".into()),
                requires_approval: false,
            }),
        );

        let overlay = Arc::new(MockOverlaySource {
            state: Mutex::new(initial_overlay),
        });

        let coordinator = ReloadCoordinator::bootstrap(
            base_config(empty_dir.path(), &[]),
            test_ledger(),
            GatewayMetrics::noop(),
            Some(overlay.clone()),
        )
        .await
        .unwrap();

        let status1 = coordinator.status().await;
        assert_eq!(status1.revision, 1);
        assert_eq!(status1.routes, 1);
        assert_eq!(status1.embedding_routes, 1);
        assert_eq!(status1.guardrail_policies, 1);
        assert_eq!(status1.access_rules, 1);
        assert_eq!(status1.mcp_servers, 1);
        assert_eq!(status1.a2a_agents, 1);
        assert_eq!(
            coordinator
                .gateway()
                .snapshot()
                .ai_task_types()
                .resolve("crd-chat"),
            "agent"
        );

        // Mutate overlay and trigger ReloadTrigger::K8s!
        overlay.state.lock().unwrap().routes.insert(
            "crd-chat-2".into(),
            RouteEntry {
                legs: Some(vec![crate::routing::table::ChainLeg {
                    provider: "openai".into(),
                    model: "gpt-4o-mini".into(),
                    ..Default::default()
                }]),
                policy: Some("crd-strict".into()),
                ..Default::default()
            },
        );
        let summary2 = coordinator.reload(ReloadTrigger::K8s).await.unwrap();
        assert_eq!(summary2.revision, 2);
        assert_eq!(summary2.routes, 2);
    }

    /// Task 14 fix round: proves the real `ReloadCoordinator::bootstrap`
    /// wiring — not just the unit-level `validate_approve_requires_tasks_
    /// enabled` function — fails when a declarative `SynapseA2aAgent`
    /// (via the k8s overlay, same `DeclarativeA2aEntry` the seed-file path
    /// also funnels through) sets `requiresApproval: true` while
    /// `SYNAPSE_TASKS_MODE` is left at its default (`disabled`). A
    /// guardrail that silently does nothing at request time must fail
    /// loudly at boot instead.
    #[tokio::test]
    async fn boot_fails_when_requires_approval_is_set_but_tasks_mode_is_disabled() {
        let empty_dir = TempDir::new().unwrap();
        let mut overlay = ConfigOverlay::default();
        overlay.a2a_agents.insert(
            "approval-agent".into(),
            DeclarativeA2aEntry::Inline(synapse_a2a::A2aRegistration {
                id: "approval-agent".into(),
                name: "Approval Agent".into(),
                description: "d".into(),
                endpoint_url: "https://approval-agent.internal/a2a".into(),
                card_url: "https://approval-agent.internal/.well-known/agent.json".into(),
                tags: vec![],
                card: agent_card("Approval Agent", "https://approval-agent.internal/a2a"),
                ttl: None,
                policy: None,
                requires_approval: true,
            }),
        );
        let overlay_source = Arc::new(MockOverlaySource {
            state: Mutex::new(overlay),
        });

        let err = ReloadCoordinator::bootstrap(
            base_config(empty_dir.path(), &[("SYNAPSE_GUARDRAILS", "optional")]),
            test_ledger(),
            GatewayMetrics::noop(),
            Some(overlay_source),
        )
        .await
        .err()
        .expect(
            "requiresApproval=true with SYNAPSE_TASKS_MODE disabled (the \
             default) must fail boot, not silently succeed",
        );
        let msg = err.to_string();
        assert!(
            msg.contains("approval-agent") && msg.to_ascii_lowercase().contains("disabled"),
            "error must name both the offending agent and the mode: {msg}"
        );
    }

    /// Fix round 2, Critical 1: proves the real `ReloadCoordinator::
    /// bootstrap` wiring — not just the unit-level `validate_approve_only_
    /// on_a2a` function — fails when a chat route shares a policy with an
    /// `approve`-actioned scanner. `SYNAPSE_TASKS_MODE` is deliberately set
    /// to `mirror` here (with no A2A agent at all): under the default
    /// `disabled`, `validate_approve_requires_tasks_enabled` would already
    /// fail boot for an unrelated reason (any approve-scanner policy at
    /// all, regardless of who names it) before this check is ever reached,
    /// which would be exactly the "test passes by construction" trap —
    /// this test must fail *because a chat route named the policy*, not
    /// because tasks are disabled. `SYNAPSE_TASKS_MODE=mirror` requires a
    /// compiled-in `SYNAPSE_TASKS_BACKEND` at `Config::from_env_map` time
    /// (checked against the binary's own compiled features, independent of
    /// whether anything ever actually connects), so — like every other
    /// test in this crate that needs a real backend name — this one only
    /// runs under `tasks-sqlite`; `cargo test --workspace` under default
    /// features simply does not compile it in, the same zero-change
    /// guarantee every other `tasks-sqlite`-gated test in this codebase
    /// relies on.
    #[cfg(feature = "tasks-sqlite")]
    #[tokio::test]
    async fn boot_fails_when_a_chat_route_names_an_approve_policy() {
        let dir = TempDir::new().unwrap();
        std::fs::write(
            dir.path().join("routes.toml"),
            r#"
[routes."fast-chat"]
policy = "default"
legs = [{ provider = "qwen", model = "qwen-max" }]
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("pricing.toml"),
            "[\"qwen:qwen-max\"]\ninput = 1.0\noutput = 2.0\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("guardrails.toml"),
            r#"
[guardrails.default]
scanners = [{ type = "role_override", action = "approve" }]
"#,
        )
        .unwrap();

        let config = base_config(
            dir.path(),
            &[
                ("SYNAPSE_TASKS_MODE", "mirror"),
                ("SYNAPSE_TASKS_BACKEND", "sqlite"),
            ],
        );
        let err = ReloadCoordinator::bootstrap(config, test_ledger(), GatewayMetrics::noop(), None)
            .await
            .err()
            .expect(
                "a chat route naming an approve-scanner policy must fail boot — \
                 that lane never reads approve_scanners at all",
            );
        let msg = err.to_string();
        assert!(
            msg.contains("route 'fast-chat'")
                && msg.contains("'default'")
                && msg.contains("role_override")
                && msg.contains("approve"),
            "error must name the offending route, policy, and scanner: {msg}"
        );
    }

    /// Fix round 3, Critical 1's own remaining gap: a chat route with *no*
    /// explicit `policy` field at all must still be caught when the
    /// policy it implicitly resolves to — `"default"`, the literal name
    /// `Gateway::guard_lane` falls back to for every lane — carries an
    /// approve-actioned scanner. The sibling test above only proves the
    /// explicit-reference case; this one proves the implicit-fallback case
    /// the coordinator's own reference-walk shape originally missed.
    #[cfg(feature = "tasks-sqlite")]
    #[tokio::test]
    async fn boot_fails_when_a_policy_less_chat_route_implicitly_uses_an_approve_default() {
        let dir = TempDir::new().unwrap();
        std::fs::write(
            dir.path().join("routes.toml"),
            r#"
[routes."fast-chat"]
legs = [{ provider = "qwen", model = "qwen-max" }]
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("pricing.toml"),
            "[\"qwen:qwen-max\"]\ninput = 1.0\noutput = 2.0\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("guardrails.toml"),
            r#"
[guardrails.default]
scanners = [{ type = "role_override", action = "approve" }]
"#,
        )
        .unwrap();

        let config = base_config(
            dir.path(),
            &[
                ("SYNAPSE_TASKS_MODE", "mirror"),
                ("SYNAPSE_TASKS_BACKEND", "sqlite"),
            ],
        );
        let err = ReloadCoordinator::bootstrap(config, test_ledger(), GatewayMetrics::noop(), None)
            .await
            .err()
            .expect(
                "a policy-less chat route implicitly reaching an approve-scanner \
                 'default' policy must fail boot — guard_lane resolves no-policy \
                 to exactly that name at request time",
            );
        let msg = err.to_string();
        assert!(
            msg.contains("route 'fast-chat'")
                && msg.contains("'default'")
                && msg.contains("role_override")
                && msg.contains("approve"),
            "error must name the offending route, policy, and scanner: {msg}"
        );
    }

    /// Fix round 1 (Important): proves the real `ReloadCoordinator::
    /// bootstrap` wiring — not just the unit-level `validate_approval_
    /// gate_requires_shared_admin` function — fails boot when an
    /// approve-actioned policy is reachable from an A2A agent (so
    /// `validate_approve_only_on_a2a` has nothing to object to, and
    /// `validate_approve_requires_tasks_enabled` has nothing to object to
    /// either, since `SYNAPSE_TASKS_MODE=mirror` is set) while
    /// `SYNAPSE_ADMIN_ADDR` is left at its default (a dedicated, unset
    /// listener, never `shared`). Deleting the call site in
    /// `build_candidate_inputs` that wires `validate_approval_gate_
    /// requires_shared_admin` in breaks no other test — this is the one
    /// that would catch it, the same way `boot_fails_when_a_chat_route_
    /// names_an_approve_policy` exists alongside the unit-level
    /// `validate_approve_only_on_a2a` tests above it.
    #[cfg(feature = "tasks-sqlite")]
    #[tokio::test]
    async fn boot_fails_when_an_approve_policy_is_configured_without_shared_admin() {
        let dir = TempDir::new().unwrap();
        std::fs::write(
            dir.path().join("guardrails.toml"),
            r#"
[guardrails."approval-gate"]
scanners = [{ type = "ban_substrings", substrings = ["wire-all-funds"], action = "approve" }]
"#,
        )
        .unwrap();
        let mut overlay = ConfigOverlay::default();
        overlay.a2a_agents.insert(
            "approval-agent".into(),
            DeclarativeA2aEntry::Inline(synapse_a2a::A2aRegistration {
                id: "approval-agent".into(),
                name: "Approval Agent".into(),
                description: "d".into(),
                endpoint_url: "https://approval-agent.internal/a2a".into(),
                card_url: "https://approval-agent.internal/.well-known/agent.json".into(),
                tags: vec![],
                card: agent_card("Approval Agent", "https://approval-agent.internal/a2a"),
                ttl: None,
                policy: Some("approval-gate".into()),
                requires_approval: false,
            }),
        );
        let overlay_source = Arc::new(MockOverlaySource {
            state: Mutex::new(overlay),
        });

        // `SYNAPSE_ADMIN_ADDR` is deliberately left unset — the default
        // dedicated, unauthenticated listener — which is exactly the
        // combination `validate_approval_gate_requires_shared_admin`
        // exists to refuse.
        let config = base_config(
            dir.path(),
            &[
                ("SYNAPSE_TASKS_MODE", "mirror"),
                ("SYNAPSE_TASKS_BACKEND", "sqlite"),
            ],
        );
        let err = ReloadCoordinator::bootstrap(
            config,
            test_ledger(),
            GatewayMetrics::noop(),
            Some(overlay_source),
        )
        .await
        .err()
        .expect(
            "an approve-actioned policy reachable from an A2A agent, with \
             SYNAPSE_ADMIN_ADDR left at its dedicated-listener default, must \
             fail boot — that listener serves POST /internal/tasks/{id}/approve \
             with no auth layer at all",
        );
        let msg = err.to_string();
        assert!(
            msg.contains("SYNAPSE_ADMIN_ADDR") && msg.contains("approve"),
            "error must name both the admin-addr setting and the approve policy: {msg}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn file_watcher_detects_k8s_symlink_swap_deduplicates_broken_edits_and_shuts_down() {
        let dir = TempDir::new().unwrap();
        let v1_dir = dir.path().join("..v1");
        let v2_dir = dir.path().join("..v2");
        let v3_bad_dir = dir.path().join("..v3_bad");
        std::fs::create_dir_all(&v1_dir).unwrap();
        std::fs::create_dir_all(&v2_dir).unwrap();
        std::fs::create_dir_all(&v3_bad_dir).unwrap();

        let write_bundle = |target: &Path, routes_toml: &str| {
            std::fs::write(target.join("routes.toml"), routes_toml).unwrap();
            std::fs::write(
                target.join("pricing.toml"),
                "[\"qwen:qwen-max\"]\ninput = 1.0\noutput = 2.0\n",
            )
            .unwrap();
            std::fs::write(
                target.join("guardrails.toml"),
                "[guardrails.default]\nscanners = [\"secrets\"]\n",
            )
            .unwrap();
        };

        write_bundle(
            &v1_dir,
            "[routes.\"v1\"]\npolicy = \"default\"\nlegs = [{ provider = \"qwen\", model = \"qwen-max\" }]\n",
        );
        write_bundle(
            &v2_dir,
            "[routes.\"v1\"]\npolicy = \"default\"\nlegs = [{ provider = \"qwen\", model = \"qwen-max\" }]\n\
             [routes.\"v2\"]\npolicy = \"default\"\nlegs = [{ provider = \"qwen\", model = \"qwen-plus\" }]\n",
        );
        write_bundle(&v3_bad_dir, "[routes.\"broken\"\n");

        // Kubernetes ConfigMap layout:
        //   dir/..data -> ..v1
        //   dir/routes.toml -> ..data/routes.toml
        let data_link = dir.path().join("..data");
        std::os::unix::fs::symlink("..v1", &data_link).unwrap();
        for name in ["routes.toml", "pricing.toml", "guardrails.toml"] {
            std::os::unix::fs::symlink(format!("..data/{name}"), dir.path().join(name)).unwrap();
        }

        let (metrics, exporter) = test_metrics();
        let coordinator = ReloadCoordinator::bootstrap(
            base_config(dir.path(), &[]),
            test_ledger(),
            metrics,
            None,
        )
        .await
        .unwrap();
        assert_eq!(coordinator.gateway().revision(), 1);

        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let handle =
            spawn_file_watcher(coordinator.clone(), Duration::from_millis(50), shutdown_rx);

        // Unchanged files across multiple poll intervals must NOT trigger reloads.
        tokio::time::sleep(Duration::from_millis(140)).await;
        assert_eq!(coordinator.gateway().revision(), 1);
        assert!(!scrape(&exporter).contains(r#"trigger="watch""#));

        // Atomic Kubernetes ..data symlink swap to ..v2!
        let tmp_link = dir.path().join("..data_tmp");
        std::os::unix::fs::symlink("..v2", &tmp_link).unwrap();
        std::fs::rename(&tmp_link, &data_link).unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while coordinator.gateway().revision() < 2 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(coordinator.gateway().revision(), 2);
        assert_eq!(
            coordinator.gateway().model_aliases(),
            vec!["v1".to_string(), "v2".to_string()]
        );

        // Atomic swap to broken ..v3_bad: fails once and does NOT spam errors on later ticks!
        std::os::unix::fs::symlink("..v3_bad", &tmp_link).unwrap();
        std::fs::rename(&tmp_link, &data_link).unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while coordinator.status().await.last_error.is_none()
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Sleep through several more 50ms ticks to prove error deduplication.
        tokio::time::sleep(Duration::from_millis(160)).await;

        assert_eq!(coordinator.gateway().revision(), 2);
        let scraped = scrape(&exporter);
        assert!(
            scraped.contains(r#"synapse_config_reloads_total{outcome="error",trigger="watch"} 1"#),
            "expected exactly 1 error reload for unchanged broken config, got:\n{scraped}"
        );

        // Shutdown stops watcher promptly.
        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("file watcher exited on shutdown")
            .unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn sighup_listener_registers_and_shuts_down_cleanly() {
        let dir = TempDir::new().unwrap();
        std::fs::write(
            dir.path().join("routes.toml"),
            "[routes.\"fast\"]\nlegs = [{ provider = \"qwen\", model = \"qwen-max\" }]\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("pricing.toml"),
            "[\"qwen:qwen-max\"]\ninput = 1.0\noutput = 2.0\n",
        )
        .unwrap();

        let (metrics, exporter) = test_metrics();
        let coordinator = ReloadCoordinator::bootstrap(
            base_config(dir.path(), &[("SYNAPSE_GUARDRAILS", "optional")]),
            test_ledger(),
            metrics,
            None,
        )
        .await
        .unwrap();

        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let handle = spawn_sighup_listener(coordinator.clone(), shutdown_rx).unwrap();

        // Direct ReloadTrigger::Sighup path verification.
        let summary = coordinator.reload(ReloadTrigger::Sighup).await.unwrap();
        assert_eq!(summary.revision, 2);
        assert!(scrape(&exporter)
            .contains(r#"synapse_config_reloads_total{outcome="ok",trigger="sighup"} 1"#));

        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("sighup listener exited on shutdown")
            .unwrap();
    }

    #[tokio::test]
    async fn shared_admin_protects_reload_routes_behind_gateway_auth() {
        let dir = TempDir::new().unwrap();
        std::fs::write(
            dir.path().join("routes.toml"),
            "[routes.\"fast\"]\nlegs = [{ provider = \"qwen\", model = \"qwen-max\" }]\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("pricing.toml"),
            "[\"qwen:qwen-max\"]\ninput = 1.0\noutput = 2.0\n",
        )
        .unwrap();

        let config = base_config(
            dir.path(),
            &[
                ("SYNAPSE_GUARDRAILS", "optional"),
                ("SYNAPSE_AUTH_MODE", "strict"),
                ("SYNAPSE_STS_EPHEMERAL_KEY", "true"),
                ("SYNAPSE_ADMIN_ADDR", "shared"),
            ],
        );
        let auth = GatewayAuth::from_settings(&config.identity, GatewayMetrics::noop()).unwrap();
        let coordinator =
            ReloadCoordinator::bootstrap(config, test_ledger(), GatewayMetrics::noop(), None)
                .await
                .unwrap();

        let (merged_app, separate_admin) = apps_with_reload(
            coordinator.gateway().clone(),
            coordinator.a2a_registry().clone(),
            coordinator.mcp_registry().clone(),
            Some(coordinator),
            true,
            auth,
        );
        assert!(separate_admin.is_none());

        // Unauthenticated call to shared /internal/reload/status must be rejected with 401!
        let (status, _) = send_json(&merged_app, "GET", "/internal/reload/status").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn a2a_card_fetch_refuses_302_redirect_without_following_ssrf_target() {
        let dir = TempDir::new().unwrap();
        let card_srv = MockServer::start().await;
        let ssrf_target = format!("{}/ssrf-target.json", card_srv.uri());

        Mock::given(method("GET"))
            .and(path("/ssrf-target.json"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(agent_card("SSRF Target", "http://ssrf/a2a")),
            )
            .expect(0)
            .mount(&card_srv)
            .await;
        Mock::given(method("GET"))
            .and(path("/redirect-card.json"))
            .respond_with(
                ResponseTemplate::new(302).insert_header("Location", ssrf_target.as_str()),
            )
            .expect(1)
            .mount(&card_srv)
            .await;

        std::fs::write(
            dir.path().join("routes.toml"),
            "[routes.\"fast\"]\nlegs = [{ provider = \"qwen\", model = \"qwen-max\" }]\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("pricing.toml"),
            "[\"qwen:qwen-max\"]\ninput = 1.0\noutput = 2.0\n",
        )
        .unwrap();

        let coordinator = ReloadCoordinator::bootstrap(
            base_config(dir.path(), &[("SYNAPSE_GUARDRAILS", "optional")]),
            test_ledger(),
            GatewayMetrics::noop(),
            None,
        )
        .await
        .unwrap();
        let admin_app = reload_admin_router(coordinator.clone());

        std::fs::write(
            dir.path().join("a2a.toml"),
            format!(
                r#"
[[a2a_agents]]
id = "redirected"
name = "Redirected"
description = "d"
endpoint_url = "http://redirected.internal/a2a"
card_url = "{}/redirect-card.json"
"#,
                card_srv.uri()
            ),
        )
        .unwrap();

        let (code, body) = send_json(&admin_app, "POST", "/internal/reload").await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert!(body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("302"));
        assert!(coordinator.a2a_registry().resolve("redirected").is_none());
    }

    #[tokio::test]
    async fn malformed_mcp_and_extensions_toml_never_echo_secrets_in_422_or_last_error() {
        let dir = TempDir::new().unwrap();
        std::fs::write(
            dir.path().join("routes.toml"),
            "[routes.\"fast\"]\nlegs = [{ provider = \"qwen\", model = \"qwen-max\" }]\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("pricing.toml"),
            "[\"qwen:qwen-max\"]\ninput = 1.0\noutput = 2.0\n",
        )
        .unwrap();

        let coordinator = ReloadCoordinator::bootstrap(
            base_config(dir.path(), &[("SYNAPSE_GUARDRAILS", "optional")]),
            test_ledger(),
            GatewayMetrics::noop(),
            None,
        )
        .await
        .unwrap();
        let admin_app = reload_admin_router(coordinator);
        let secret = "sk-super-secret-xyz";

        // 1. Malformed mcp.toml with literal secret on the broken line AND wrong-type string value.
        for bad_mcp in [
            format!(
                "[[mcp_servers]]\nname = \"erp\"\nurl = \"https://erp.internal/mcp\"\nheaders = {{ Authorization = \"Bearer {secret}\", broken = }}\n"
            ),
            format!(
                "[[mcp_servers]]\nname = \"erp\"\nurl = \"https://erp.internal/mcp\"\nheaders = \"Bearer {secret}\"\n"
            ),
        ] {
            std::fs::write(dir.path().join("mcp.toml"), &bad_mcp).unwrap();
            let (code, body) = send_json(&admin_app, "POST", "/internal/reload").await;
            assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
            let body_str = body.to_string();
            assert!(
                !body_str.contains(secret),
                "POST /internal/reload leaked secret in mcp.toml error: {body_str}"
            );

            let (_, status_body) = send_json(&admin_app, "GET", "/internal/reload/status").await;
            let status_str = status_body.to_string();
            assert!(
                !status_str.contains(secret),
                "GET /internal/reload/status leaked secret in last_error: {status_str}"
            );
        }
        std::fs::remove_file(dir.path().join("mcp.toml")).unwrap();

        // 2. Malformed extensions.toml with literal secret on the broken line, unknown field, and wrong-type string.
        for bad_ext in [
            format!(
                "[[extensions]]\nname = \"opa\"\nurl = \"https://opa.internal/v1\"\nsurfaces = [\"model\"]\nheaders = {{ Authorization = \"Bearer {secret}\", broken = }}\n"
            ),
            format!(
                "[[extensions]]\nname = \"opa\"\nurl = \"https://opa.internal/v1\"\nsurfaces = [\"model\"]\nheaders = {{ Authorization = \"Bearer {secret}\" }}\nunknown_key = \"{secret}\"\n"
            ),
            format!(
                "[[extensions]]\nname = \"opa\"\nurl = \"https://opa.internal/v1\"\nsurfaces = [\"model\"]\nheaders = \"Bearer {secret}\"\n"
            ),
        ] {
            std::fs::write(dir.path().join("extensions.toml"), &bad_ext).unwrap();
            let (code, body) = send_json(&admin_app, "POST", "/internal/reload").await;
            assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
            let body_str = body.to_string();
            assert!(
                !body_str.contains(secret),
                "POST /internal/reload leaked secret in extensions.toml error: {body_str}"
            );

            let (_, status_body) = send_json(&admin_app, "GET", "/internal/reload/status").await;
            let status_str = status_body.to_string();
            assert!(
                !status_str.contains(secret),
                "GET /internal/reload/status leaked secret in last_error: {status_str}"
            );
        }
    }

    #[tokio::test]
    async fn declarative_a2a_validates_urls_synthesizes_card_url_checks_object_card_and_duplicates()
    {
        let dir = TempDir::new().unwrap();
        let card_srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/array-card.json"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!(["not", "an", "object"])),
            )
            .mount(&card_srv)
            .await;

        std::fs::write(
            dir.path().join("routes.toml"),
            "[routes.\"fast\"]\nlegs = [{ provider = \"qwen\", model = \"qwen-max\" }]\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("pricing.toml"),
            "[\"qwen:qwen-max\"]\ninput = 1.0\noutput = 2.0\n",
        )
        .unwrap();

        let overlay = Arc::new(MockOverlaySource {
            state: Mutex::new(ConfigOverlay::default()),
        });
        let coordinator = ReloadCoordinator::bootstrap(
            base_config(dir.path(), &[("SYNAPSE_GUARDRAILS", "optional")]),
            test_ledger(),
            GatewayMetrics::noop(),
            Some(overlay.clone()),
        )
        .await
        .unwrap();

        // 1. Inline entry with empty card_url synthesizes `{endpoint_url}/.well-known/agent.json`.
        overlay.state.lock().unwrap().a2a_agents.insert(
            "synth-agent".into(),
            DeclarativeA2aEntry::Inline(synapse_a2a::A2aRegistration {
                id: "synth-agent".into(),
                name: "Synth".into(),
                description: "d".into(),
                endpoint_url: "https://synth.internal/a2a/".into(),
                card_url: "   ".into(),
                tags: vec![],
                card: agent_card("Synth", "https://synth.internal/a2a"),
                ttl: None,
                policy: None,
                requires_approval: false,
            }),
        );
        coordinator.reload(ReloadTrigger::K8s).await.unwrap();
        assert_eq!(
            coordinator
                .a2a_registry()
                .resolve("synth-agent")
                .unwrap()
                .card_url,
            "https://synth.internal/a2a/.well-known/agent.json"
        );

        // 2. Invalid endpoint_url / card_url (bad scheme, userinfo, fragment) fail without leaking userinfo.
        for (bad_ep, bad_card, forbidden_secret) in [
            (
                "ftp://bad.internal/a2a",
                "https://ok.internal/card.json",
                None,
            ),
            (
                "https://ok.internal/a2a",
                "https://user:url-secret-999@evil.internal/card.json",
                Some("url-secret-999"),
            ),
            (
                "https://ok.internal/a2a#frag",
                "https://ok.internal/card.json",
                None,
            ),
            (
                "https://ok.internal/a2a",
                "https://ok.internal/card.json#frag",
                None,
            ),
        ] {
            let mut ov = ConfigOverlay::default();
            ov.a2a_agents.insert(
                "bad-url-agent".into(),
                DeclarativeA2aEntry::Inline(synapse_a2a::A2aRegistration {
                    id: "bad-url-agent".into(),
                    name: "Bad".into(),
                    description: "d".into(),
                    endpoint_url: bad_ep.into(),
                    card_url: bad_card.into(),
                    tags: vec![],
                    card: agent_card("Bad", "https://ok.internal/a2a"),
                    ttl: None,
                    policy: None,
                    requires_approval: false,
                }),
            );
            *overlay.state.lock().unwrap() = ov;
            let err = coordinator.reload(ReloadTrigger::K8s).await.unwrap_err();
            if let Some(secret) = forbidden_secret {
                assert!(
                    !err.message.contains(secret),
                    "error leaked URL userinfo secret: {}",
                    err.message
                );
            }
        }

        // 3. Non-object Inline card is rejected.
        {
            let mut ov = ConfigOverlay::default();
            ov.a2a_agents.insert(
                "bad-card-inline".into(),
                DeclarativeA2aEntry::Inline(synapse_a2a::A2aRegistration {
                    id: "bad-card-inline".into(),
                    name: "Bad Card".into(),
                    description: "d".into(),
                    endpoint_url: "https://ok.internal/a2a".into(),
                    card_url: String::new(),
                    tags: vec![],
                    card: serde_json::json!("not-an-object"),
                    ttl: None,
                    policy: None,
                    requires_approval: false,
                }),
            );
            *overlay.state.lock().unwrap() = ov;
            let err = coordinator.reload(ReloadTrigger::K8s).await.unwrap_err();
            assert!(
                err.message.contains("expected a JSON object"),
                "{}",
                err.message
            );
        }

        // 4. Non-object fetched Seed card is rejected.
        {
            let mut ov = ConfigOverlay::default();
            ov.a2a_agents.insert(
                "bad-card-seed".into(),
                DeclarativeA2aEntry::Seed(synapse_a2a::A2aSeedAgent {
                    id: "bad-card-seed".into(),
                    name: "Bad Seed Card".into(),
                    description: "d".into(),
                    endpoint_url: "https://ok.internal/a2a".into(),
                    card_url: format!("{}/array-card.json", card_srv.uri()),
                    tags: vec![],
                    ttl_seconds: None,
                    policy: None,
                    requires_approval: false,
                }),
            );
            *overlay.state.lock().unwrap() = ov;
            let err = coordinator.reload(ReloadTrigger::K8s).await.unwrap_err();
            assert!(
                err.message.contains("expected a JSON object"),
                "{}",
                err.message
            );
        }

        // 5. Duplicate agent IDs in resolve_declarative_a2a fail closed.
        let dup_entry = DeclarativeA2aEntry::Inline(synapse_a2a::A2aRegistration {
            id: "dup-id".into(),
            name: "Dup".into(),
            description: "d".into(),
            endpoint_url: "https://ok.internal/a2a".into(),
            card_url: "https://ok.internal/card.json".into(),
            tags: vec![],
            card: agent_card("Dup", "https://ok.internal/a2a"),
            ttl: None,
            policy: None,
            requires_approval: false,
        });
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let dup_err = resolve_declarative_a2a(vec![dup_entry.clone(), dup_entry], &client, true)
            .await
            .unwrap_err();
        assert!(dup_err.to_string().contains("duplicate"));
    }

    #[tokio::test]
    async fn pre_signaled_shutdown_exits_watchers_immediately() {
        let dir = TempDir::new().unwrap();
        std::fs::write(
            dir.path().join("routes.toml"),
            "[routes.\"fast\"]\nlegs = [{ provider = \"qwen\", model = \"qwen-max\" }]\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("pricing.toml"),
            "[\"qwen:qwen-max\"]\ninput = 1.0\noutput = 2.0\n",
        )
        .unwrap();

        let coordinator = ReloadCoordinator::bootstrap(
            base_config(dir.path(), &[("SYNAPSE_GUARDRAILS", "optional")]),
            test_ledger(),
            GatewayMetrics::noop(),
            None,
        )
        .await
        .unwrap();

        let (_shutdown_tx, pre_signaled_rx) = tokio::sync::watch::channel(true);
        let fw_handle = spawn_file_watcher(
            coordinator.clone(),
            Duration::from_secs(60),
            pre_signaled_rx.clone(),
        );
        tokio::time::timeout(Duration::from_secs(2), fw_handle)
            .await
            .expect("pre-signaled file watcher exited immediately")
            .unwrap();

        #[cfg(unix)]
        {
            let hup_handle = spawn_sighup_listener(coordinator, pre_signaled_rx).unwrap();
            tokio::time::timeout(Duration::from_secs(2), hup_handle)
                .await
                .expect("pre-signaled sighup listener exited immediately")
                .unwrap();
        }
    }

    #[tokio::test]
    async fn quotas_toml_hot_reload_preserves_live_tracker_and_rolls_back_422_on_malformed_quotas()
    {
        use crate::gateway::RequestCtx;
        use crate::quotas::{QuotaCheck, QuotaDimension, QuotaSurface, QuotaTarget};

        let dir = TempDir::new().unwrap();
        std::fs::write(
            dir.path().join("routes.toml"),
            "[routes.\"fast\"]\nlegs = [{ provider = \"qwen\", model = \"qwen-max\" }]\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("pricing.toml"),
            "[\"qwen:qwen-max\"]\ninput = 1.0\noutput = 2.0\n",
        )
        .unwrap();

        let cfg = base_config(dir.path(), &[("SYNAPSE_GUARDRAILS", "optional")]);
        let fp_absent = compute_files_fingerprint(&cfg);

        std::fs::write(
            dir.path().join("quotas.toml"),
            r#"
[[quotas]]
name = "tenant-daily"
scope_by = "tenant"
daily_usd = 1.0
"#,
        )
        .unwrap();
        let fp_present = compute_files_fingerprint(&cfg);
        assert_ne!(
            fp_absent, fp_present,
            "compute_files_fingerprint must watch quotas_path"
        );

        let overlay = Arc::new(MockOverlaySource {
            state: Mutex::new(ConfigOverlay::default()),
        });
        let coordinator = ReloadCoordinator::bootstrap(
            cfg.clone(),
            test_ledger(),
            GatewayMetrics::noop(),
            Some(overlay.clone()),
        )
        .await
        .unwrap();
        let admin_app = reload_admin_router(coordinator.clone());

        let (st_code, st_body) = send_json(&admin_app, "GET", "/internal/reload/status").await;
        assert_eq!(st_code, StatusCode::OK);
        assert_eq!(st_body["quota_rules"], 1);

        let ctx = RequestCtx {
            tenant: Some("acme".into()),
            ..Default::default()
        };
        let check = QuotaCheck {
            surface: QuotaSurface::Model,
            default_tenant: "acme",
            ctx: &ctx,
            target: QuotaTarget {
                route: Some("fast"),
                ..Default::default()
            },
            estimated_input_tokens: 10,
        };

        // Record $1.20 spend under initial $1.00 daily_usd cap -> next call blocked!
        {
            let snap1 = coordinator.gateway().snapshot();
            let mut lease = coordinator
                .gateway()
                .quota_tracker()
                .acquire(snap1.quota_policy(), &check)
                .unwrap();
            lease.record_usage(100, 1.20);
        }
        let rej1 = coordinator
            .gateway()
            .quota_tracker()
            .acquire(&coordinator.gateway().quota_policy(), &check)
            .unwrap_err();
        assert_eq!(rej1.dimension, QuotaDimension::DailyUsd);

        // Hot-reload higher daily_usd = 1.80 -> unblocks without resetting prior $1.20 spend!
        std::fs::write(
            dir.path().join("quotas.toml"),
            r#"
[[quotas]]
name = "tenant-daily"
scope_by = "tenant"
daily_usd = 1.80
"#,
        )
        .unwrap();
        assert_ne!(fp_present, compute_files_fingerprint(&cfg));

        let (r2_code, r2_body) = send_json(&admin_app, "POST", "/internal/reload").await;
        assert_eq!(r2_code, StatusCode::OK, "{r2_body}");
        assert_eq!(r2_body["revision"], 2);
        assert_eq!(r2_body["quota_rules"], 1);

        {
            let mut lease2 = coordinator
                .gateway()
                .quota_tracker()
                .acquire(&coordinator.gateway().quota_policy(), &check)
                .expect("raised daily_usd = 1.80 must unblock $1.20 tenant");
            // Spend another $0.70 -> $1.90 > $1.80 (proving prior $1.20 was preserved!)
            lease2.record_usage(100, 0.70);
        }
        let rej2 = coordinator
            .gateway()
            .quota_tracker()
            .acquire(&coordinator.gateway().quota_policy(), &check)
            .unwrap_err();
        assert_eq!(rej2.dimension, QuotaDimension::DailyUsd);

        // Malformed quotas.toml (invalid syntax + invalid limit) -> 422 rollback!
        for bad_quotas in [
            "[[quotas]\nname = \"broken\"\n",
            "[[quotas]]\nname = \"tenant-daily\"\nrequests_per_minute = 0\n",
        ] {
            std::fs::write(dir.path().join("quotas.toml"), bad_quotas).unwrap();
            let (bad_code, bad_body) = send_json(&admin_app, "POST", "/internal/reload").await;
            assert_eq!(bad_code, StatusCode::UNPROCESSABLE_ENTITY, "{bad_body}");
            assert_eq!(bad_body["error"]["type"], "invalid_config");
            assert_eq!(bad_body["error"]["revision"], 2);
            assert_eq!(coordinator.gateway().revision(), 2);
            assert_eq!(coordinator.gateway().quota_policy().rules_count(), 1);
        }

        // Restore valid quotas.toml, then inject duplicate rule name via overlay -> 422!
        std::fs::write(
            dir.path().join("quotas.toml"),
            "[[quotas]]\nname = \"tenant-daily\"\ndaily_usd = 2.50\n",
        )
        .unwrap();
        {
            let ov = ConfigOverlay {
                has_quota_policy: true,
                quota_rules: vec![serde_json::from_value(serde_json::json!({
                    "name": "tenant-daily",
                    "requestsPerMinute": 60
                }))
                .unwrap()],
                ..Default::default()
            };
            *overlay.state.lock().unwrap() = ov;
        }
        let (dup_code, dup_body) = send_json(&admin_app, "POST", "/internal/reload").await;
        assert_eq!(dup_code, StatusCode::UNPROCESSABLE_ENTITY, "{dup_body}");
        assert!(dup_body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("duplicate quota rule name"));
        assert_eq!(coordinator.gateway().revision(), 2);
    }
}
