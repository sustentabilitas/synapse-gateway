//! Direct REST + NDJSON watch Kubernetes CRD controller (`synapse.sustentabilitas.io/v1alpha1`)
//! backed by `reqwest` + `rustls` (`aws-lc-rs`), feeding [`crate::reload::ReloadCoordinator`]
//! via [`K8sResourceStore`] (`impl OverlaySource`).

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use futures::StreamExt;
use parking_lot::RwLock;
use reqwest::header::{HeaderName, HeaderValue, AUTHORIZATION};
use reqwest::StatusCode;
use rustls::pki_types::CertificateDer;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::config::Config;
use crate::guard::validate::check_policy;
use crate::guard::{ClassifierConfig, ModelArmorConfig, Policy, PolicyMode, ScannerSpec};
use crate::rbac::AccessRuleConfig;
use crate::reload::{
    read_optional_file, ConfigOverlay, DeclarativeA2aEntry, OverlaySource, ReloadCoordinator,
    ReloadTrigger,
};
use crate::routing::embeddings::EmbeddingEntry;
use crate::routing::table::{ChainLeg, JevRouterConfig, RouteEntry, RouteTable, Tier};

pub const CRD_GROUP: &str = "synapse.sustentabilitas.io";
pub const CRD_VERSION: &str = "v1alpha1";
pub const SERVICEACCOUNT_NAMESPACE_PATH: &str =
    "/var/run/secrets/kubernetes.io/serviceaccount/namespace";

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const LIST_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_WATCH_TIMEOUT_SECS: u64 = 290;
const WATCH_TIMEOUT_GRACE_SECS: u64 = 20;
const DEFAULT_DEBOUNCE_WINDOW: Duration = Duration::from_millis(200);
const DEFAULT_INITIAL_BACKOFF: Duration = Duration::from_millis(500);
const DEFAULT_MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Maximum byte length of a single NDJSON watch line (`4 MiB`). Exceeding lines
/// abort the watch stream and force a full relist.
pub const MAX_WATCH_LINE_BYTES: usize = 4 * 1024 * 1024;

/// Embedding route specification inside `SynapseRoute.spec.embedding`.
pub type EmbeddingRouteSpec = EmbeddingEntry;

/// The six Synapse Kubernetes CustomResourceDefinition kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CrdKind {
    Route,
    GuardrailPolicy,
    AccessPolicy,
    McpServer,
    A2aAgent,
    QuotaPolicy,
}

impl CrdKind {
    pub const ALL: [Self; 6] = [
        Self::Route,
        Self::GuardrailPolicy,
        Self::AccessPolicy,
        Self::McpServer,
        Self::A2aAgent,
        Self::QuotaPolicy,
    ];

    pub const fn plural(self) -> &'static str {
        match self {
            Self::Route => "synapseroutes",
            Self::GuardrailPolicy => "synapseguardrailpolicies",
            Self::AccessPolicy => "synapseaccesspolicies",
            Self::McpServer => "synapsemcpservers",
            Self::A2aAgent => "synapsea2aagents",
            Self::QuotaPolicy => "synapsequotapolicies",
        }
    }

    pub const fn kind_name(self) -> &'static str {
        match self {
            Self::Route => "SynapseRoute",
            Self::GuardrailPolicy => "SynapseGuardrailPolicy",
            Self::AccessPolicy => "SynapseAccessPolicy",
            Self::McpServer => "SynapseMcpServer",
            Self::A2aAgent => "SynapseA2aAgent",
            Self::QuotaPolicy => "SynapseQuotaPolicy",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Route => 0,
            Self::GuardrailPolicy => 1,
            Self::AccessPolicy => 2,
            Self::McpServer => 3,
            Self::A2aAgent => 4,
            Self::QuotaPolicy => 5,
        }
    }
}

impl fmt::Display for CrdKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.kind_name())
    }
}

/// Spec for `SynapseRoute` (`synapseroutes.synapse.sustentabilitas.io/v1alpha1`).
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SynapseRouteSpec {
    #[serde(default)]
    pub alias: Option<String>,
    #[serde(default)]
    pub policy: Option<String>,
    #[serde(default, alias = "aiTaskType")]
    pub ai_task_type: Option<String>,
    #[serde(default)]
    pub legs: Option<Vec<ChainLeg>>,
    #[serde(default)]
    pub strategy: Option<String>,
    #[serde(default, alias = "jevRouter")]
    pub jev_router: Option<JevRouterConfig>,
    #[serde(default)]
    pub tiers: Vec<Tier>,
    #[serde(default)]
    pub embedding: Option<EmbeddingRouteSpec>,
}

fn default_holdback() -> usize {
    256
}

/// Spec for `SynapseGuardrailPolicy` (`synapseguardrailpolicies.synapse.sustentabilitas.io/v1alpha1`).
///
/// Fields are defined explicitly (rather than `#[serde(flatten)]`) so `#[serde(deny_unknown_fields)]`
/// strictly rejects typos at the CRD `spec` level.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SynapseGuardrailPolicySpec {
    #[serde(default)]
    pub policy: Option<String>,
    #[serde(default)]
    pub mode: PolicyMode,
    pub scanners: Vec<ScannerSpec>,
    #[serde(default)]
    pub classifier: Option<ClassifierConfig>,
    #[serde(default, alias = "modelArmor")]
    pub model_armor: Option<ModelArmorConfig>,
    #[serde(default, alias = "outputScanners")]
    pub output_scanners: Vec<ScannerSpec>,
    #[serde(default = "default_holdback", alias = "outputHoldbackChars")]
    pub output_holdback_chars: usize,
}

impl SynapseGuardrailPolicySpec {
    pub fn into_policy(self) -> Policy {
        Policy {
            mode: self.mode,
            scanners: self.scanners,
            classifier: self.classifier,
            model_armor: self.model_armor,
            output_scanners: self.output_scanners,
            output_holdback_chars: self.output_holdback_chars,
        }
    }
}

/// Spec for `SynapseAccessPolicy` (`synapseaccesspolicies.synapse.sustentabilitas.io/v1alpha1`).
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SynapseAccessPolicySpec {
    pub rules: Vec<AccessRuleConfig>,
}

/// Spec for `SynapseQuotaPolicy` (`synapsequotapolicies.synapse.sustentabilitas.io/v1alpha1`).
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SynapseQuotaPolicySpec {
    #[serde(default)]
    pub rules: Vec<crate::quotas::QuotaRuleConfig>,
}

struct RedactedMap<'a>(&'a HashMap<String, String>);

impl fmt::Debug for RedactedMap<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut keys: Vec<&str> = self.0.keys().map(String::as_str).collect();
        keys.sort_unstable();
        let mut map = f.debug_map();
        for key in keys {
            map.entry(&key, &"[REDACTED]");
        }
        map.finish()
    }
}

/// Spec for `SynapseMcpServer` (`synapsemcpservers.synapse.sustentabilitas.io/v1alpha1`).
#[derive(Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SynapseMcpServerSpec {
    #[serde(default)]
    pub name: Option<String>,
    pub url: String,
    #[serde(default)]
    pub policy: Option<String>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
}

impl fmt::Debug for SynapseMcpServerSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SynapseMcpServerSpec")
            .field("name", &self.name)
            .field("url", &self.url)
            .field("policy", &self.policy)
            .field("headers", &RedactedMap(&self.headers))
            .finish()
    }
}

impl SynapseMcpServerSpec {
    /// Deserialize a [`SynapseMcpServerSpec`] from JSON while redacting string
    /// literals in any serde error so secret header values never leak.
    pub fn from_json_value(value: Value) -> anyhow::Result<Self> {
        serde_json::from_value(value)
            .map_err(|err| anyhow::anyhow!("{}", redact_serde_string_values(&err.to_string())))
    }
}

/// Spec for `SynapseA2aAgent` (`synapsea2aagents.synapse.sustentabilitas.io/v1alpha1`).
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SynapseA2aAgentSpec {
    #[serde(default)]
    pub id: Option<String>,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(alias = "endpointUrl")]
    pub endpoint_url: String,
    #[serde(default, alias = "cardUrl")]
    pub card_url: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub policy: Option<String>,
    #[serde(default)]
    pub card: Option<Value>,
    /// Task 14, spec §5.5: every `message/send` (or stream-opening call) to
    /// this agent is parked for human approval regardless of guardrail
    /// content matches — the CRD-level counterpart of a scanner configured
    /// with `action = "approve"`.
    #[serde(default, alias = "requiresApproval")]
    pub requires_approval: bool,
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

const MAX_IDENTIFIER_BYTES: usize = 256;
const MIN_HEALTHY_WATCH_DURATION: Duration = Duration::from_secs(1);

fn validate_optional_policy_ref(
    raw: Option<String>,
    kind: CrdKind,
    obj_ref: &str,
    field_label: &str,
) -> anyhow::Result<Option<String>> {
    let Some(s) = raw else {
        return Ok(None);
    };
    anyhow::ensure!(
        !s.chars().any(char::is_control),
        "{kind} {obj_ref}: {field_label} must not contain control characters"
    );
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    anyhow::ensure!(
        trimmed.len() <= MAX_IDENTIFIER_BYTES,
        "{kind} {obj_ref}: {field_label} exceeds {MAX_IDENTIFIER_BYTES} bytes"
    );
    Ok(Some(trimmed.to_string()))
}

fn normalize_optional_str(raw: Option<String>) -> Option<String> {
    raw.and_then(|s| {
        let trimmed = s.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    })
}

fn resolve_named_identifier(
    explicit: Option<&str>,
    meta_name: &str,
    kind: CrdKind,
    ns: &str,
    field_label: &str,
) -> anyhow::Result<String> {
    match explicit {
        Some(raw) => {
            anyhow::ensure!(
                !raw.chars().any(char::is_control),
                "{kind} {ns}/{meta_name}: spec.{field_label} must not contain control characters"
            );
            let trimmed = raw.trim();
            anyhow::ensure!(
                !trimmed.is_empty(),
                "{kind} {ns}/{meta_name}: spec.{field_label} must not be empty"
            );
            anyhow::ensure!(
                trimmed.len() <= MAX_IDENTIFIER_BYTES,
                "{kind} {ns}/{meta_name}: spec.{field_label} exceeds {MAX_IDENTIFIER_BYTES} bytes"
            );
            Ok(trimmed.to_string())
        }
        None => {
            anyhow::ensure!(
                !meta_name.chars().any(char::is_control),
                "{kind} {ns}/{meta_name:?}: metadata.name must not contain control characters"
            );
            let trimmed = meta_name.trim();
            anyhow::ensure!(
                !trimmed.is_empty() && trimmed == meta_name,
                "{kind} {ns}/{meta_name:?}: metadata.name must not be empty or have surrounding whitespace"
            );
            anyhow::ensure!(
                trimmed.len() <= MAX_IDENTIFIER_BYTES,
                "{kind} {ns}/{meta_name}: metadata.name exceeds {MAX_IDENTIFIER_BYTES} bytes"
            );
            Ok(trimmed.to_string())
        }
    }
}

fn validate_stored_key(kind: CrdKind, ns: &str, meta_name: &str) -> anyhow::Result<String> {
    validate_dns1123_label(ns)
        .with_context(|| format!("{kind} ({ns:?}/{meta_name:?}): invalid metadata.namespace"))?;
    validate_dns1123_subdomain(meta_name)
        .with_context(|| format!("{kind} ({ns}/{meta_name:?}): invalid metadata.name"))?;
    Ok(format!("{ns}/{meta_name}"))
}

/// Map of `(namespace, metadata.name) -> raw spec JSON` for one [`CrdKind`].
pub type KindStoreMap = BTreeMap<(String, String), Value>;

/// In-memory Kubernetes CRD cache storing raw `serde_json::Value` `spec`s per
/// `(namespace, metadata.name)` so malformed CRDs fail candidate reloads
/// all-or-nothing and recover cleanly on `MODIFIED` or `DELETED`.
#[derive(Default)]
pub struct K8sResourceStore {
    kinds: RwLock<[KindStoreMap; 6]>,
}

impl fmt::Debug for K8sResourceStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let guard = self.kinds.read();
        let mut s = f.debug_struct("K8sResourceStore");
        for kind in CrdKind::ALL {
            let keys: Vec<String> = guard[kind.index()]
                .keys()
                .map(|(ns, name)| format!("{ns}/{name}"))
                .collect();
            s.field(kind.plural(), &keys);
        }
        s.finish()
    }
}

impl K8sResourceStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert or update `(namespace, name) -> spec` for `kind`.
    pub fn upsert(&self, kind: CrdKind, namespace: String, name: String, spec: Value) {
        self.kinds.write()[kind.index()].insert((namespace, name), spec);
    }

    /// Remove `(namespace, name)` from `kind`, returning `true` if it was present.
    pub fn remove(&self, kind: CrdKind, namespace: &str, name: &str) -> bool {
        self.kinds.write()[kind.index()]
            .remove(&(namespace.to_string(), name.to_string()))
            .is_some()
    }

    /// Atomically replace the entire object map for `kind` (e.g. on initial list or relist),
    /// returning `true` if the stored contents changed.
    pub fn replace_kind(&self, kind: CrdKind, next: KindStoreMap) -> bool {
        let mut guard = self.kinds.write();
        let slot = &mut guard[kind.index()];
        if *slot == next {
            return false;
        }
        *slot = next;
        true
    }

    /// Count of cached objects for `kind`.
    pub fn len_of(&self, kind: CrdKind) -> usize {
        self.kinds.read()[kind.index()].len()
    }

    /// Whether all six CRD maps are empty.
    pub fn is_empty(&self) -> bool {
        let guard = self.kinds.read();
        guard.iter().all(BTreeMap::is_empty)
    }
}

impl OverlaySource for K8sResourceStore {
    fn build_overlay(&self, env: &HashMap<String, String>) -> anyhow::Result<ConfigOverlay> {
        let snapshot: [KindStoreMap; 6] = self.kinds.read().clone();
        let mut overlay = ConfigOverlay::default();

        // 1. SynapseRoute (chat routes, ai_task_types, and embedding routes)
        let mut seen_route_aliases: HashMap<String, String> = HashMap::new();
        for ((ns, meta_name), raw_spec) in &snapshot[CrdKind::Route.index()] {
            let obj_ref = validate_stored_key(CrdKind::Route, ns, meta_name)?;
            let spec: SynapseRouteSpec = serde_json::from_value(raw_spec.clone())
                .with_context(|| format!("SynapseRoute {obj_ref}: invalid spec"))?;
            let alias = resolve_named_identifier(
                spec.alias.as_deref(),
                meta_name,
                CrdKind::Route,
                ns,
                "alias",
            )?;

            if let Some(prev_ref) = seen_route_aliases.insert(alias.clone(), obj_ref.clone()) {
                anyhow::bail!(
                    "duplicate SynapseRoute alias '{alias}' claimed by both {prev_ref} and {obj_ref}"
                );
            }

            if let Some(mut emb) = spec.embedding {
                if spec.legs.is_some()
                    || spec.strategy.is_some()
                    || spec.jev_router.is_some()
                    || !spec.tiers.is_empty()
                    || spec.ai_task_type.is_some()
                {
                    anyhow::bail!(
                        "SynapseRoute {obj_ref} (alias '{alias}'): spec.embedding is mutually exclusive with chat route fields (legs, strategy, jevRouter, tiers, aiTaskType)"
                    );
                }
                let top_policy = validate_optional_policy_ref(
                    spec.policy,
                    CrdKind::Route,
                    &obj_ref,
                    "spec.policy",
                )?;
                emb.policy = validate_optional_policy_ref(
                    emb.policy,
                    CrdKind::Route,
                    &obj_ref,
                    "spec.embedding.policy",
                )?;
                if let Some(tp) = top_policy {
                    match &emb.policy {
                        Some(ep) if ep != &tp => {
                            anyhow::bail!(
                                "SynapseRoute {obj_ref} (alias '{alias}'): conflicting spec.policy '{tp}' and spec.embedding.policy '{ep}'"
                            );
                        }
                        None => emb.policy = Some(tp),
                        Some(_) => {}
                    }
                }
                anyhow::ensure!(
                    emb.dimensions > 0,
                    "SynapseRoute {obj_ref} (embedding alias '{alias}'): dimensions must be > 0"
                );
                anyhow::ensure!(
                    !emb.legs.is_empty(),
                    "SynapseRoute {obj_ref} (embedding alias '{alias}'): legs must not be empty"
                );
                overlay.embed_routes.insert(alias, emb);
            } else {
                if let Some(raw_task) = spec.ai_task_type {
                    let task = raw_task.trim();
                    anyhow::ensure!(
                        !task.is_empty() && !task.chars().any(char::is_control),
                        "SynapseRoute {obj_ref} (alias '{alias}'): invalid aiTaskType '{raw_task}'"
                    );
                    overlay
                        .ai_task_types
                        .insert(alias.clone(), task.to_string());
                }

                let policy = validate_optional_policy_ref(
                    spec.policy,
                    CrdKind::Route,
                    &obj_ref,
                    "spec.policy",
                )?;
                let entry = RouteEntry {
                    legs: spec.legs,
                    policy,
                    strategy: spec.strategy,
                    jev_router: spec.jev_router,
                    tiers: spec.tiers,
                };
                RouteTable::default()
                    .with_overlays(BTreeMap::from([(alias.clone(), entry.clone())]))
                    .with_context(|| format!("SynapseRoute {obj_ref} (alias '{alias}')"))?;
                overlay.routes.insert(alias, entry);
            }
        }

        // 2. SynapseGuardrailPolicy
        let mut seen_policies: HashMap<String, String> = HashMap::new();
        for ((ns, meta_name), raw_spec) in &snapshot[CrdKind::GuardrailPolicy.index()] {
            let obj_ref = validate_stored_key(CrdKind::GuardrailPolicy, ns, meta_name)?;
            let spec: SynapseGuardrailPolicySpec = serde_json::from_value(raw_spec.clone())
                .with_context(|| format!("SynapseGuardrailPolicy {obj_ref}: invalid spec"))?;
            let policy_name = resolve_named_identifier(
                spec.policy.as_deref(),
                meta_name,
                CrdKind::GuardrailPolicy,
                ns,
                "policy",
            )?;

            if let Some(prev_ref) = seen_policies.insert(policy_name.clone(), obj_ref.clone()) {
                anyhow::bail!(
                    "duplicate SynapseGuardrailPolicy '{policy_name}' claimed by both {prev_ref} and {obj_ref}"
                );
            }

            let policy = spec.into_policy();
            check_policy(&policy_name, &policy)
                .with_context(|| format!("SynapseGuardrailPolicy {obj_ref}"))?;
            overlay.guardrail_policies.insert(policy_name, policy);
        }

        // 3. SynapseAccessPolicy (deterministic (namespace, metadata.name) order)
        let access_policy_map = &snapshot[CrdKind::AccessPolicy.index()];
        overlay.has_access_policy = !access_policy_map.is_empty();
        for ((ns, meta_name), raw_spec) in access_policy_map {
            let obj_ref = validate_stored_key(CrdKind::AccessPolicy, ns, meta_name)?;
            let spec: SynapseAccessPolicySpec = serde_json::from_value(raw_spec.clone())
                .with_context(|| format!("SynapseAccessPolicy {obj_ref}: invalid spec"))?;
            overlay.access_rules.extend(spec.rules);
        }

        // 4. SynapseMcpServer (redacting serde errors & header secrets)
        let mut seen_mcp_names: HashMap<String, String> = HashMap::new();
        for ((ns, meta_name), raw_spec) in &snapshot[CrdKind::McpServer.index()] {
            let obj_ref = validate_stored_key(CrdKind::McpServer, ns, meta_name)?;
            let spec = SynapseMcpServerSpec::from_json_value(raw_spec.clone())
                .with_context(|| format!("SynapseMcpServer {obj_ref}: invalid spec"))?;
            let server_name = resolve_named_identifier(
                spec.name.as_deref(),
                meta_name,
                CrdKind::McpServer,
                ns,
                "name",
            )?;

            anyhow::ensure!(
                synapse_mcp::is_valid_server_name(&server_name),
                "SynapseMcpServer {obj_ref}: invalid server name {server_name:?}"
            );
            if let Some(prev_ref) = seen_mcp_names.insert(server_name.clone(), obj_ref.clone()) {
                anyhow::bail!(
                    "duplicate SynapseMcpServer name '{server_name}' claimed by both {prev_ref} and {obj_ref}"
                );
            }

            let url = synapse_mcp::validate_upstream_url(&spec.url).with_context(|| {
                format!("SynapseMcpServer {obj_ref} ('{server_name}'): invalid url")
            })?;
            let headers = synapse_mcp::expand_headers_with_env(&spec.headers, env, &server_name)
                .with_context(|| format!("SynapseMcpServer {obj_ref} ('{server_name}')"))?;
            let policy = validate_optional_policy_ref(
                spec.policy,
                CrdKind::McpServer,
                &obj_ref,
                "spec.policy",
            )?;

            overlay.mcp_servers.insert(
                server_name.clone(),
                synapse_mcp::McpRegistration {
                    name: server_name,
                    url,
                    ttl: None,
                    policy,
                    headers,
                },
            );
        }

        // 5. SynapseA2aAgent
        let mut seen_a2a_ids: HashMap<String, String> = HashMap::new();
        for ((ns, meta_name), raw_spec) in &snapshot[CrdKind::A2aAgent.index()] {
            let obj_ref = validate_stored_key(CrdKind::A2aAgent, ns, meta_name)?;
            let spec: SynapseA2aAgentSpec = serde_json::from_value(raw_spec.clone())
                .with_context(|| format!("SynapseA2aAgent {obj_ref}: invalid spec"))?;
            let agent_id = resolve_named_identifier(
                spec.id.as_deref(),
                meta_name,
                CrdKind::A2aAgent,
                ns,
                "id",
            )?;

            anyhow::ensure!(
                synapse_a2a::is_valid_agent_id(&agent_id),
                "SynapseA2aAgent {obj_ref}: invalid agent id {agent_id:?}"
            );
            if let Some(prev_ref) = seen_a2a_ids.insert(agent_id.clone(), obj_ref.clone()) {
                anyhow::bail!(
                    "duplicate SynapseA2aAgent id '{agent_id}' claimed by both {prev_ref} and {obj_ref}"
                );
            }
            let agent_name = spec.name.trim();
            anyhow::ensure!(
                !agent_name.is_empty() && !spec.name.chars().any(char::is_control),
                "SynapseA2aAgent {obj_ref} ('{agent_id}'): spec.name must not be empty or contain control characters"
            );

            let endpoint_url = synapse_mcp::validate_upstream_url(&spec.endpoint_url)
                .with_context(|| {
                    format!("SynapseA2aAgent {obj_ref} ('{agent_id}'): invalid endpointUrl")
                })?;
            let explicit_card_url = match normalize_optional_str(spec.card_url) {
                Some(cu) => Some(synapse_mcp::validate_upstream_url(&cu).with_context(|| {
                    format!("SynapseA2aAgent {obj_ref} ('{agent_id}'): invalid cardUrl")
                })?),
                None => None,
            };
            let policy = validate_optional_policy_ref(
                spec.policy,
                CrdKind::A2aAgent,
                &obj_ref,
                "spec.policy",
            )?;

            let entry = match spec.card {
                Some(card_val) => {
                    anyhow::ensure!(
                        card_val.is_object(),
                        "SynapseA2aAgent {obj_ref} ('{agent_id}'): spec.card must be a JSON object"
                    );
                    DeclarativeA2aEntry::Inline(synapse_a2a::A2aRegistration {
                        id: agent_id.clone(),
                        name: agent_name.to_string(),
                        description: spec.description,
                        endpoint_url,
                        card_url: explicit_card_url.unwrap_or_default(),
                        tags: spec.tags,
                        card: card_val,
                        ttl: None,
                        policy,
                        requires_approval: spec.requires_approval,
                    })
                }
                None => {
                    let resolved_card_url = match explicit_card_url {
                        Some(cu) => cu,
                        None => {
                            let synthesized = format!(
                                "{}/.well-known/agent.json",
                                endpoint_url.trim_end_matches('/')
                            );
                            synapse_mcp::validate_upstream_url(&synthesized).with_context(|| {
                                format!(
                                    "SynapseA2aAgent {obj_ref} ('{agent_id}'): invalid synthesized cardUrl"
                                )
                            })?
                        }
                    };
                    DeclarativeA2aEntry::Seed(synapse_a2a::A2aSeedAgent {
                        id: agent_id.clone(),
                        name: agent_name.to_string(),
                        description: spec.description,
                        endpoint_url,
                        card_url: resolved_card_url,
                        tags: spec.tags,
                        ttl_seconds: None,
                        policy,
                        requires_approval: spec.requires_approval,
                    })
                }
            };

            overlay.a2a_agents.insert(agent_id, entry);
        }

        // 6. SynapseQuotaPolicy (deterministic (namespace, metadata.name) order)
        let quota_policy_map = &snapshot[CrdKind::QuotaPolicy.index()];
        overlay.has_quota_policy = !quota_policy_map.is_empty();
        let mut seen_quota_rules: HashMap<String, String> = HashMap::new();
        for ((ns, meta_name), raw_spec) in quota_policy_map {
            let obj_ref = validate_stored_key(CrdKind::QuotaPolicy, ns, meta_name)?;
            let spec: SynapseQuotaPolicySpec = serde_json::from_value(raw_spec.clone())
                .with_context(|| format!("SynapseQuotaPolicy {obj_ref}: invalid spec"))?;
            for rule in spec.rules {
                crate::quotas::QuotaPolicy::from_configs(vec![rule.clone()])
                    .with_context(|| format!("SynapseQuotaPolicy {obj_ref}"))?;
                if let Some(prev_ref) = seen_quota_rules.insert(rule.name.clone(), obj_ref.clone())
                {
                    if prev_ref == obj_ref {
                        anyhow::bail!(
                            "SynapseQuotaPolicy {obj_ref}: duplicate quota rule name '{}'",
                            rule.name
                        );
                    }
                    anyhow::bail!(
                        "duplicate SynapseQuotaPolicy rule '{}' claimed by both {prev_ref} and {obj_ref}",
                        rule.name
                    );
                }
                overlay.quota_rules.push(rule);
            }
        }

        Ok(overlay)
    }
}

/// Validate a Kubernetes DNS-1123 label (`1..=63` lowercase ASCII `[a-z0-9-]`
/// bytes starting and ending with `[a-z0-9]`).
pub fn validate_dns1123_label(label: &str) -> anyhow::Result<&str> {
    let bytes = label.as_bytes();
    let (Some(&first), Some(&last)) = (bytes.first(), bytes.last()) else {
        anyhow::bail!(
            "invalid Kubernetes namespace '': must be 1..=63 lowercase DNS-1123 characters"
        );
    };
    if bytes.len() > 63
        || !(first.is_ascii_lowercase() || first.is_ascii_digit())
        || !(last.is_ascii_lowercase() || last.is_ascii_digit())
        || !bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
    {
        anyhow::bail!(
            "invalid Kubernetes namespace '{label}': must be a valid DNS-1123 label (1..=63 '[a-z0-9-]', starting and ending with '[a-z0-9]')"
        );
    }
    Ok(label)
}

/// Validate a Kubernetes DNS-1123 subdomain (`1..=253` bytes, dot-separated
/// non-empty segments each valid per [`validate_dns1123_label`]).
pub fn validate_dns1123_subdomain(name: &str) -> anyhow::Result<&str> {
    if name.is_empty() || name.len() > 253 {
        anyhow::bail!(
            "invalid Kubernetes object name {name:?}: must be 1..=253 DNS-1123 subdomain characters"
        );
    }
    for segment in name.split('.') {
        if segment.is_empty() || validate_dns1123_label(segment).is_err() {
            anyhow::bail!(
                "invalid Kubernetes object name {name:?}: must consist of dot-separated DNS-1123 labels"
            );
        }
    }
    Ok(name)
}

fn validate_wire_object_identity(
    scope: &WatchScope,
    meta: &K8sObjectMeta,
) -> anyhow::Result<(String, String)> {
    if meta.name.chars().any(char::is_control) {
        anyhow::bail!("metadata.name contains control characters");
    }
    let name = meta.name.trim();
    validate_dns1123_subdomain(name)?;

    let ns = match meta.namespace.as_deref() {
        Some(raw_ns) => {
            if raw_ns.chars().any(char::is_control) {
                anyhow::bail!("metadata.namespace contains control characters");
            }
            let trimmed_ns = raw_ns.trim();
            if trimmed_ns.is_empty() {
                scope.default_object_namespace()
            } else {
                validate_dns1123_label(trimmed_ns)?;
                trimmed_ns
            }
        }
        None => scope.default_object_namespace(),
    };

    if let WatchScope::Namespaced(expected_ns) = scope {
        anyhow::ensure!(
            ns == expected_ns,
            "object namespace {ns:?} does not match watched namespace {expected_ns:?}"
        );
    }

    Ok((ns.to_string(), name.to_string()))
}

/// Namespace scope watched by [`K8sClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchScope {
    AllNamespaces,
    Namespaced(String),
}

impl WatchScope {
    /// Resolve [`WatchScope`] from [`Config`], reading
    /// `/var/run/secrets/kubernetes.io/serviceaccount/namespace` when
    /// `config.k8s_namespace` is unset and falling back to `"default"`.
    pub fn from_config(config: &Config) -> anyhow::Result<Self> {
        Self::from_config_with_ns_file(config, Path::new(SERVICEACCOUNT_NAMESPACE_PATH))
    }

    pub fn from_config_with_ns_file(config: &Config, ns_file: &Path) -> anyhow::Result<Self> {
        if let Some(raw) = config
            .k8s_namespace
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if raw == "*" {
                return Ok(Self::AllNamespaces);
            }
            validate_dns1123_label(raw)?;
            return Ok(Self::Namespaced(raw.to_string()));
        }

        let ns_path_str = ns_file.to_string_lossy();
        match read_optional_file(&ns_path_str, "Kubernetes serviceaccount namespace file")? {
            Some(raw) => {
                let trimmed = raw.trim();
                validate_dns1123_label(trimmed)?;
                Ok(Self::Namespaced(trimmed.to_string()))
            }
            None => Ok(Self::Namespaced("default".to_string())),
        }
    }

    fn default_object_namespace(&self) -> &str {
        match self {
            Self::Namespaced(ns) => ns.as_str(),
            Self::AllNamespaces => "default",
        }
    }
}

fn validate_k8s_api_url(raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed
            .bytes()
            .any(|b| b <= 0x20 || b >= 0x7f || matches!(b, b'?' | b'#' | b'@' | b'\\'))
    {
        anyhow::bail!(
            "invalid Kubernetes API URL '{raw}': must not contain userinfo, query, fragment, or control characters"
        );
    }
    let parsed = reqwest::Url::parse(trimmed)
        .map_err(|e| anyhow::anyhow!("invalid Kubernetes API URL '{raw}': {e}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        anyhow::bail!(
            "invalid Kubernetes API URL '{raw}': scheme must be 'http' or 'https', got '{}'",
            parsed.scheme()
        );
    }
    if parsed.host_str().is_none_or(str::is_empty) {
        anyhow::bail!("invalid Kubernetes API URL '{raw}': missing host");
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        anyhow::bail!(
            "invalid Kubernetes API URL '{raw}': must not contain userinfo, query, or fragment"
        );
    }
    Ok(trimmed.trim_end_matches('/').to_string())
}

fn build_k8s_tls_config(ca_path: &Path) -> anyhow::Result<rustls::ClientConfig> {
    let pem_bytes = std::fs::read(ca_path)
        .with_context(|| format!("reading Kubernetes CA bundle '{}'", ca_path.display()))?;
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut pem_bytes.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parsing Kubernetes CA bundle '{}'", ca_path.display()))?;
    anyhow::ensure!(
        !certs.is_empty(),
        "Kubernetes CA bundle '{}' contains no PEM certificates",
        ca_path.display()
    );

    let mut roots = rustls::RootCertStore::empty();
    for (idx, cert) in certs.into_iter().enumerate() {
        roots.add(cert).with_context(|| {
            format!(
                "adding certificate #{idx} from Kubernetes CA bundle '{}'",
                ca_path.display()
            )
        })?;
    }

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut tls_cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("configuring rustls protocol versions for Kubernetes client")?
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(tls_cfg)
}

async fn is_truly_absent_async(path: &Path, read_err: &std::io::Error) -> bool {
    read_err.kind() == std::io::ErrorKind::NotFound
        && matches!(
            tokio::fs::symlink_metadata(path).await,
            Err(ref meta_err) if meta_err.kind() == std::io::ErrorKind::NotFound
        )
}

#[derive(Deserialize)]
struct K8sListResponse {
    #[serde(default)]
    metadata: K8sListMeta,
    #[serde(default)]
    items: Vec<K8sWireObject>,
}

#[derive(Default, Deserialize)]
struct K8sListMeta {
    #[serde(default, rename = "resourceVersion")]
    resource_version: Option<String>,
}

#[derive(Deserialize)]
struct K8sWireObject {
    #[serde(default)]
    metadata: K8sObjectMeta,
    #[serde(default)]
    spec: Value,
}

#[derive(Default, Deserialize)]
struct K8sObjectMeta {
    #[serde(default)]
    name: String,
    #[serde(default)]
    namespace: Option<String>,
    #[serde(default, rename = "resourceVersion")]
    resource_version: Option<String>,
}

#[derive(Deserialize)]
struct K8sWatchEvent {
    #[serde(rename = "type")]
    event_type: String,
    object: Value,
}

#[derive(Default, Deserialize)]
struct K8sStatusObject {
    #[serde(default)]
    code: Option<u16>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

enum ListResult {
    Listed {
        resource_version: String,
        items: KindStoreMap,
    },
    NotInstalled,
}

/// Direct Kubernetes REST + streaming NDJSON watch HTTP client using `aws-lc-rs`
/// TLS and per-request projected ServiceAccount token rotation.
pub struct K8sClient {
    http: reqwest::Client,
    api_url: String,
    is_https: bool,
    scope: WatchScope,
    token_path: PathBuf,
}

impl fmt::Debug for K8sClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("K8sClient")
            .field("api_url", &self.api_url)
            .field("is_https", &self.is_https)
            .field("scope", &self.scope)
            .field("token_path", &self.token_path)
            .finish()
    }
}

impl K8sClient {
    pub fn from_config(config: &Config) -> anyhow::Result<Self> {
        let scope = WatchScope::from_config(config)?;
        Self::with_scope(config, scope)
    }

    pub fn with_scope(config: &Config, scope: WatchScope) -> anyhow::Result<Self> {
        let raw_url = config
            .k8s_api_url
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("Kubernetes client requires k8s_api_url"))?;
        let api_url = validate_k8s_api_url(raw_url)?;
        let is_https = api_url.starts_with("https://");

        // Intentional: no global `.timeout(...)` so long-lived watch streams are
        // governed by per-request timeouts (`30s` list, `310s` watch).
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(CONNECT_TIMEOUT);

        if is_https {
            let tls_cfg = build_k8s_tls_config(Path::new(&config.k8s_ca_path))?;
            builder = builder.use_preconfigured_tls(tls_cfg);
        }

        let http = builder
            .build()
            .context("building reqwest client for Kubernetes API")?;

        Ok(Self {
            http,
            api_url,
            is_https,
            scope,
            token_path: PathBuf::from(&config.k8s_token_path),
        })
    }

    pub fn api_url(&self) -> &str {
        &self.api_url
    }

    pub fn scope(&self) -> &WatchScope {
        &self.scope
    }

    pub fn collection_url(&self, kind: CrdKind) -> String {
        match &self.scope {
            WatchScope::Namespaced(ns) => format!(
                "{}/apis/{CRD_GROUP}/{CRD_VERSION}/namespaces/{ns}/{}",
                self.api_url,
                kind.plural()
            ),
            WatchScope::AllNamespaces => format!(
                "{}/apis/{CRD_GROUP}/{CRD_VERSION}/{}",
                self.api_url,
                kind.plural()
            ),
        }
    }

    /// Read and validate the projected ServiceAccount Bearer token before each HTTP
    /// request so Kubernetes token rotation is picked up automatically without restart.
    /// Never echoes the token value in errors.
    async fn resolve_auth_header(&self) -> anyhow::Result<Option<HeaderValue>> {
        let raw = match tokio::fs::read_to_string(&self.token_path).await {
            Ok(s) => s,
            Err(err) if !self.is_https && is_truly_absent_async(&self.token_path, &err).await => {
                return Ok(None);
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "reading Kubernetes serviceaccount token '{}'",
                        self.token_path.display()
                    )
                });
            }
        };

        let token = raw.trim();
        anyhow::ensure!(
            !token.is_empty(),
            "Kubernetes serviceaccount token '{}' is empty",
            self.token_path.display()
        );
        anyhow::ensure!(
            !token.chars().any(|c| c.is_whitespace() || c.is_control()),
            "Kubernetes serviceaccount token '{}' contains invalid whitespace or control characters",
            self.token_path.display()
        );
        let formatted = format!("Bearer {token}");
        let mut hdr = HeaderValue::from_str(&formatted).map_err(|_| {
            anyhow::anyhow!(
                "Kubernetes serviceaccount token '{}' contains invalid HTTP header bytes",
                self.token_path.display()
            )
        })?;
        hdr.set_sensitive(true);
        Ok(Some(hdr))
    }

    fn attach_auth(
        &self,
        req: reqwest::RequestBuilder,
        maybe_auth: Option<HeaderValue>,
    ) -> reqwest::RequestBuilder {
        match maybe_auth {
            Some(hdr) => req.header(AUTHORIZATION, hdr),
            None => req,
        }
    }

    async fn list_kind(&self, kind: CrdKind) -> anyhow::Result<ListResult> {
        let auth_hdr = self.resolve_auth_header().await?;
        let url = self.collection_url(kind);
        let req = self
            .attach_auth(self.http.get(&url), auth_hdr)
            .header(HeaderName::from_static("accept"), "application/json")
            .timeout(LIST_REQUEST_TIMEOUT);

        let resp = req
            .send()
            .await
            .with_context(|| format!("listing {kind} from {url}"))?;
        let status = resp.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(ListResult::NotInstalled);
        }
        if !status.is_success() {
            let body_preview = read_error_preview(resp).await;
            anyhow::bail!("HTTP {status} listing {kind} from {url}: {body_preview}");
        }

        let parsed: K8sListResponse = resp
            .json()
            .await
            .with_context(|| format!("decoding {kind} list JSON from {url}"))?;

        let rv = parsed
            .metadata
            .resource_version
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "0".to_string());

        let mut items = KindStoreMap::new();
        for item in parsed.items {
            let (ns, name) = match validate_wire_object_identity(&self.scope, &item.metadata) {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::warn!(
                        kind = %kind,
                        name = ?item.metadata.name,
                        namespace = ?item.metadata.namespace,
                        error = %err,
                        "skipping listed Kubernetes object with invalid metadata"
                    );
                    continue;
                }
            };
            items.insert((ns, name), item.spec);
        }

        Ok(ListResult::Listed {
            resource_version: rv,
            items,
        })
    }

    async fn open_watch(
        &self,
        kind: CrdKind,
        resource_version: &str,
        watch_timeout_secs: u64,
    ) -> anyhow::Result<reqwest::Response> {
        let auth_hdr = self.resolve_auth_header().await?;
        let url = self.collection_url(kind);
        let timeout_param = watch_timeout_secs.to_string();
        let client_timeout =
            Duration::from_secs(watch_timeout_secs.saturating_add(WATCH_TIMEOUT_GRACE_SECS));

        let req = self
            .attach_auth(self.http.get(&url), auth_hdr)
            .header(HeaderName::from_static("accept"), "application/json")
            .query(&[
                ("watch", "true"),
                ("allowWatchBookmarks", "true"),
                ("timeoutSeconds", timeout_param.as_str()),
                ("resourceVersion", resource_version),
            ])
            .timeout(client_timeout);

        req.send()
            .await
            .with_context(|| format!("opening watch for {kind} at {url}"))
    }
}

async fn read_error_preview(resp: reqwest::Response) -> String {
    match resp.bytes().await {
        Ok(bytes) => {
            let capped = &bytes[..bytes.len().min(512)];
            String::from_utf8_lossy(capped).trim().to_string()
        }
        Err(_) => "<unreadable response body>".to_string(),
    }
}

/// Tuning parameters for [`K8sController`] watch loops and reload debouncing.
#[derive(Debug, Clone, Copy)]
pub struct K8sControllerOptions {
    pub debounce_window: Duration,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub watch_timeout_secs: u64,
}

impl Default for K8sControllerOptions {
    fn default() -> Self {
        Self {
            debounce_window: DEFAULT_DEBOUNCE_WINDOW,
            initial_backoff: DEFAULT_INITIAL_BACKOFF,
            max_backoff: DEFAULT_MAX_BACKOFF,
            watch_timeout_secs: DEFAULT_WATCH_TIMEOUT_SECS,
        }
    }
}

enum WatchOutcome {
    Shutdown,
    CleanEof { healthy: bool },
    Relist { after_healthy_stream: bool },
    Backoff,
}

/// Manages initial CRD synchronization and per-kind background watch streams.
pub struct K8sController {
    client: K8sClient,
    store: Arc<K8sResourceStore>,
    resource_versions: RwLock<[Option<String>; 6]>,
    options: K8sControllerOptions,
}

impl fmt::Debug for K8sController {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let rvs = self.resource_versions.read().clone();
        f.debug_struct("K8sController")
            .field("client", &self.client)
            .field("store", &self.store)
            .field("resource_versions", &rvs)
            .field("options", &self.options)
            .finish()
    }
}

impl K8sController {
    pub fn new(client: K8sClient, store: Arc<K8sResourceStore>) -> Arc<Self> {
        Self::with_options(client, store, K8sControllerOptions::default())
    }

    pub fn with_options(
        client: K8sClient,
        store: Arc<K8sResourceStore>,
        options: K8sControllerOptions,
    ) -> Arc<Self> {
        Arc::new(Self {
            client,
            store,
            resource_versions: RwLock::new(Default::default()),
            options,
        })
    }

    pub fn from_config(config: &Config) -> anyhow::Result<Arc<Self>> {
        let client = K8sClient::from_config(config)?;
        Ok(Self::new(client, Arc::new(K8sResourceStore::new())))
    }

    pub fn client(&self) -> &K8sClient {
        &self.client
    }

    pub fn store(&self) -> Arc<K8sResourceStore> {
        Arc::clone(&self.store)
    }

    pub fn resource_version_of(&self, kind: CrdKind) -> Option<String> {
        self.resource_versions.read()[kind.index()].clone()
    }

    fn set_resource_version(&self, kind: CrdKind, rv: Option<String>) {
        self.resource_versions.write()[kind.index()] = rv;
    }

    /// Perform an initial `LIST` across all 6 Synapse CRD kinds, populating
    /// [`K8sResourceStore`] and recording each kind's `metadata.resourceVersion`.
    ///
    /// A `404 Not Found` response means that CRD is not installed in the cluster yet;
    /// it is logged at `INFO` level and treated as empty (`resource_version = None`).
    /// Any other non-`2xx` status (`401`, `403`, `500`, TLS/I/O error) fails startup.
    pub async fn sync_all(&self) -> anyhow::Result<()> {
        for kind in CrdKind::ALL {
            match self.client.list_kind(kind).await? {
                ListResult::Listed {
                    resource_version,
                    items,
                } => {
                    let count = items.len();
                    self.store.replace_kind(kind, items);
                    self.set_resource_version(kind, Some(resource_version.clone()));
                    tracing::info!(
                        kind = %kind,
                        count,
                        resource_version = %resource_version,
                        "synced Kubernetes CRD collection"
                    );
                }
                ListResult::NotInstalled => {
                    self.store.replace_kind(kind, KindStoreMap::new());
                    self.set_resource_version(kind, None);
                    tracing::info!(
                        kind = %kind,
                        plural = kind.plural(),
                        "Kubernetes CRD not installed (404 Not Found); treating as empty"
                    );
                }
            }
        }
        Ok(())
    }

    /// Spawn 1 reload debouncer task and 6 per-kind watch tasks. All tasks exit
    /// immediately when `shutdown_rx` transitions to `true` or its sender drops.
    pub fn spawn_watchers(
        self: &Arc<Self>,
        coordinator: Arc<ReloadCoordinator>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Vec<JoinHandle<()>> {
        let (reload_tx, reload_rx) = mpsc::channel::<()>(1);
        let mut handles = Vec::with_capacity(CrdKind::ALL.len() + 1);

        handles.push(spawn_debouncer_task(
            coordinator,
            reload_rx,
            self.options.debounce_window,
            shutdown_rx.clone(),
        ));

        for kind in CrdKind::ALL {
            let ctrl = Arc::clone(self);
            let tx = reload_tx.clone();
            let rx = shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                ctrl.run_kind_watch_loop(kind, tx, rx).await;
            }));
        }

        handles
    }

    async fn run_kind_watch_loop(
        &self,
        kind: CrdKind,
        reload_tx: mpsc::Sender<()>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        if *shutdown_rx.borrow_and_update() {
            return;
        }

        let initial_backoff = self.options.initial_backoff.max(Duration::from_millis(5));
        let max_backoff = self.options.max_backoff.max(initial_backoff);
        let mut backoff = initial_backoff;
        let mut force_notify_after_relist = false;
        let mut consecutive_relists: u32 = 0;

        loop {
            if *shutdown_rx.borrow() {
                break;
            }

            let maybe_rv = self.resource_version_of(kind);
            let rv = match maybe_rv {
                Some(rv) => rv,
                None => {
                    let list_fut = self.client.list_kind(kind);
                    let res = tokio::select! {
                        biased;
                        changed = shutdown_rx.changed() => {
                            if changed.is_err() || *shutdown_rx.borrow_and_update() {
                                break;
                            }
                            continue;
                        }
                        r = list_fut => r,
                    };

                    match res {
                        Ok(ListResult::Listed {
                            resource_version,
                            items,
                        }) => {
                            let changed = self.store.replace_kind(kind, items);
                            self.set_resource_version(kind, Some(resource_version));
                            if consecutive_relists <= 1 {
                                backoff = initial_backoff;
                            }
                            if changed || force_notify_after_relist {
                                force_notify_after_relist = false;
                                let _ = reload_tx.try_send(());
                            }
                            continue;
                        }
                        Ok(ListResult::NotInstalled) => {
                            let changed = self.store.replace_kind(kind, KindStoreMap::new());
                            self.set_resource_version(kind, None);
                            if changed {
                                let _ = reload_tx.try_send(());
                            }
                            if sleep_interruptible(backoff, &mut shutdown_rx).await {
                                break;
                            }
                            backoff = next_backoff(backoff, max_backoff);
                            continue;
                        }
                        Err(err) => {
                            tracing::warn!(
                                kind = %kind,
                                error = %err,
                                backoff_ms = backoff.as_millis(),
                                "Kubernetes CRD list failed; backing off"
                            );
                            if sleep_interruptible(backoff, &mut shutdown_rx).await {
                                break;
                            }
                            backoff = next_backoff(backoff, max_backoff);
                            continue;
                        }
                    }
                }
            };

            match self
                .watch_once(kind, &rv, &reload_tx, &mut shutdown_rx)
                .await
            {
                WatchOutcome::Shutdown => break,
                WatchOutcome::CleanEof { healthy: true } => {
                    backoff = initial_backoff;
                    consecutive_relists = 0;
                }
                WatchOutcome::CleanEof { healthy: false } => {
                    if sleep_interruptible(backoff, &mut shutdown_rx).await {
                        break;
                    }
                    backoff = next_backoff(backoff, max_backoff);
                }
                WatchOutcome::Relist {
                    after_healthy_stream,
                } => {
                    self.set_resource_version(kind, None);
                    force_notify_after_relist = true;
                    if after_healthy_stream {
                        consecutive_relists = 1;
                        backoff = initial_backoff;
                    } else {
                        consecutive_relists = consecutive_relists.saturating_add(1);
                        if consecutive_relists >= 2 {
                            if sleep_interruptible(backoff, &mut shutdown_rx).await {
                                break;
                            }
                            backoff = next_backoff(backoff, max_backoff);
                        }
                    }
                }
                WatchOutcome::Backoff => {
                    if sleep_interruptible(backoff, &mut shutdown_rx).await {
                        break;
                    }
                    backoff = next_backoff(backoff, max_backoff);
                }
            }
        }
    }

    async fn watch_once(
        &self,
        kind: CrdKind,
        rv: &str,
        reload_tx: &mpsc::Sender<()>,
        shutdown_rx: &mut watch::Receiver<bool>,
    ) -> WatchOutcome {
        let watch_started = tokio::time::Instant::now();
        let open_fut = self
            .client
            .open_watch(kind, rv, self.options.watch_timeout_secs);
        let resp = tokio::select! {
            biased;
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow_and_update() {
                    return WatchOutcome::Shutdown;
                }
                return WatchOutcome::CleanEof { healthy: true };
            }
            res = open_fut => match res {
                Ok(r) => r,
                Err(err) => {
                    tracing::warn!(kind = %kind, error = %err, "Kubernetes watch connection failed");
                    return WatchOutcome::Backoff;
                }
            }
        };

        let status = resp.status();
        if status == StatusCode::GONE {
            tracing::info!(
                kind = %kind,
                "Kubernetes watch returned HTTP 410 Gone; relisting"
            );
            return WatchOutcome::Relist {
                after_healthy_stream: false,
            };
        }
        if status == StatusCode::NOT_FOUND {
            tracing::info!(
                kind = %kind,
                "Kubernetes CRD watch returned 404 Not Found; clearing cache and backing off"
            );
            if self.store.replace_kind(kind, KindStoreMap::new()) {
                let _ = reload_tx.try_send(());
            }
            self.set_resource_version(kind, None);
            return WatchOutcome::Backoff;
        }
        if !status.is_success() {
            let preview = read_error_preview(resp).await;
            tracing::warn!(
                kind = %kind,
                %status,
                body = %preview,
                "Kubernetes watch returned non-success HTTP status"
            );
            return WatchOutcome::Backoff;
        }

        let mut stream = resp.bytes_stream();
        let mut line_buf: Vec<u8> = Vec::new();
        let mut saw_valid_event = false;
        let is_healthy =
            |saw_ev: bool| saw_ev || watch_started.elapsed() >= MIN_HEALTHY_WATCH_DURATION;

        loop {
            let next_chunk = tokio::select! {
                biased;
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow_and_update() {
                        return WatchOutcome::Shutdown;
                    }
                    continue;
                }
                item = stream.next() => item,
            };

            let Some(chunk_res) = next_chunk else {
                if !line_buf.iter().all(u8::is_ascii_whitespace) {
                    if let Some(outcome) =
                        self.process_watch_line(kind, &line_buf, reload_tx, &mut saw_valid_event)
                    {
                        return match outcome {
                            WatchOutcome::Relist { .. } => WatchOutcome::Relist {
                                after_healthy_stream: is_healthy(saw_valid_event),
                            },
                            other => other,
                        };
                    }
                }
                return WatchOutcome::CleanEof {
                    healthy: is_healthy(saw_valid_event),
                };
            };

            let chunk = match chunk_res {
                Ok(bytes) => bytes,
                Err(err) => {
                    tracing::warn!(kind = %kind, error = %err, "Kubernetes watch stream read error");
                    return WatchOutcome::Backoff;
                }
            };

            let mut rest: &[u8] = &chunk;
            while let Some(nl_pos) = rest.iter().position(|&b| b == b'\n') {
                let before_nl = &rest[..nl_pos];
                if line_buf.len().saturating_add(before_nl.len()) > MAX_WATCH_LINE_BYTES {
                    tracing::warn!(
                        kind = %kind,
                        max_bytes = MAX_WATCH_LINE_BYTES,
                        "Kubernetes watch NDJSON line exceeded 4 MiB limit; forcing relist"
                    );
                    return WatchOutcome::Relist {
                        after_healthy_stream: is_healthy(saw_valid_event),
                    };
                }
                line_buf.extend_from_slice(before_nl);
                rest = &rest[nl_pos + 1..];

                if !line_buf.iter().all(u8::is_ascii_whitespace) {
                    let outcome =
                        self.process_watch_line(kind, &line_buf, reload_tx, &mut saw_valid_event);
                    line_buf.clear();
                    if let Some(exit) = outcome {
                        return match exit {
                            WatchOutcome::Relist { .. } => WatchOutcome::Relist {
                                after_healthy_stream: is_healthy(saw_valid_event),
                            },
                            other => other,
                        };
                    }
                } else {
                    line_buf.clear();
                }
            }

            if line_buf.len().saturating_add(rest.len()) > MAX_WATCH_LINE_BYTES {
                tracing::warn!(
                    kind = %kind,
                    max_bytes = MAX_WATCH_LINE_BYTES,
                    "Kubernetes watch NDJSON partial line exceeded 4 MiB limit; forcing relist"
                );
                return WatchOutcome::Relist {
                    after_healthy_stream: is_healthy(saw_valid_event),
                };
            }
            line_buf.extend_from_slice(rest);
        }
    }

    fn process_watch_line(
        &self,
        kind: CrdKind,
        raw_line: &[u8],
        reload_tx: &mpsc::Sender<()>,
        saw_valid_event: &mut bool,
    ) -> Option<WatchOutcome> {
        let event: K8sWatchEvent = match serde_json::from_slice(raw_line) {
            Ok(ev) => ev,
            Err(err) => {
                tracing::warn!(
                    kind = %kind,
                    error = %err,
                    "malformed JSON on Kubernetes watch stream; forcing relist"
                );
                return Some(WatchOutcome::Relist {
                    after_healthy_stream: false,
                });
            }
        };

        let scope = self.client.scope();
        match event.event_type.trim().to_ascii_uppercase().as_str() {
            "ADDED" | "MODIFIED" => {
                let obj: K8sWireObject = match serde_json::from_value(event.object) {
                    Ok(o) => o,
                    Err(err) => {
                        tracing::warn!(
                            kind = %kind,
                            error = %err,
                            "malformed object in Kubernetes watch event; forcing relist"
                        );
                        return Some(WatchOutcome::Relist {
                            after_healthy_stream: false,
                        });
                    }
                };
                if let Some(rv) = obj
                    .metadata
                    .resource_version
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
                {
                    self.set_resource_version(kind, Some(rv.to_string()));
                }
                let (ns, name) = match validate_wire_object_identity(scope, &obj.metadata) {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::warn!(
                            kind = %kind,
                            name = ?obj.metadata.name,
                            namespace = ?obj.metadata.namespace,
                            error = %err,
                            "ignoring Kubernetes watch event with invalid metadata"
                        );
                        return None;
                    }
                };
                *saw_valid_event = true;
                self.store.upsert(kind, ns, name, obj.spec);
                let _ = reload_tx.try_send(());
                None
            }
            "DELETED" => {
                let obj: K8sWireObject = match serde_json::from_value(event.object) {
                    Ok(o) => o,
                    Err(err) => {
                        tracing::warn!(
                            kind = %kind,
                            error = %err,
                            "malformed object in Kubernetes DELETED event; forcing relist"
                        );
                        return Some(WatchOutcome::Relist {
                            after_healthy_stream: false,
                        });
                    }
                };
                if let Some(rv) = obj
                    .metadata
                    .resource_version
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
                {
                    self.set_resource_version(kind, Some(rv.to_string()));
                }
                let (ns, name) = match validate_wire_object_identity(scope, &obj.metadata) {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::warn!(
                            kind = %kind,
                            name = ?obj.metadata.name,
                            namespace = ?obj.metadata.namespace,
                            error = %err,
                            "ignoring Kubernetes DELETED event with invalid metadata"
                        );
                        return None;
                    }
                };
                *saw_valid_event = true;
                self.store.remove(kind, &ns, &name);
                let _ = reload_tx.try_send(());
                None
            }
            "BOOKMARK" => {
                if let Ok(obj) = serde_json::from_value::<K8sWireObject>(event.object) {
                    if let Some(rv) = obj
                        .metadata
                        .resource_version
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
                    {
                        *saw_valid_event = true;
                        self.set_resource_version(kind, Some(rv));
                    }
                }
                None
            }
            "ERROR" => {
                let status_obj: K8sStatusObject =
                    serde_json::from_value(event.object).unwrap_or_default();
                let is_gone = status_obj.code == Some(410)
                    || status_obj.reason.as_deref().is_some_and(|r| {
                        r.eq_ignore_ascii_case("Expired") || r.eq_ignore_ascii_case("Gone")
                    });
                if is_gone {
                    tracing::info!(
                        kind = %kind,
                        code = ?status_obj.code,
                        reason = ?status_obj.reason,
                        "Kubernetes watch resourceVersion expired (410 Gone); relisting"
                    );
                    Some(WatchOutcome::Relist {
                        after_healthy_stream: false,
                    })
                } else {
                    tracing::warn!(
                        kind = %kind,
                        code = ?status_obj.code,
                        reason = ?status_obj.reason,
                        message = ?status_obj.message,
                        "Kubernetes watch received ERROR event"
                    );
                    Some(WatchOutcome::Backoff)
                }
            }
            other => {
                tracing::warn!(
                    kind = %kind,
                    event_type = ?other,
                    "unknown Kubernetes watch event type; forcing relist"
                );
                Some(WatchOutcome::Relist {
                    after_healthy_stream: false,
                })
            }
        }
    }
}

fn next_backoff(current: Duration, max: Duration) -> Duration {
    current.saturating_mul(2).min(max)
}

/// Sleep for `dur`, returning `true` if `shutdown_rx` signaled shutdown.
async fn sleep_interruptible(dur: Duration, shutdown_rx: &mut watch::Receiver<bool>) -> bool {
    if *shutdown_rx.borrow() {
        return true;
    }
    tokio::select! {
        biased;
        changed = shutdown_rx.changed() => {
            changed.is_err() || *shutdown_rx.borrow_and_update()
        }
        _ = tokio::time::sleep(dur) => false,
    }
}

fn spawn_debouncer_task(
    coordinator: Arc<ReloadCoordinator>,
    mut reload_rx: mpsc::Receiver<()>,
    debounce_window: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        if *shutdown_rx.borrow_and_update() {
            return;
        }
        let max_coalesce = debounce_window.saturating_mul(4);

        loop {
            tokio::select! {
                biased;
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow_and_update() {
                        break;
                    }
                    continue;
                }
                maybe_sig = reload_rx.recv() => {
                    if maybe_sig.is_none() {
                        break;
                    }
                }
            }

            let window_start = tokio::time::Instant::now();
            let max_deadline = window_start + max_coalesce;
            let sleep = tokio::time::sleep(debounce_window);
            tokio::pin!(sleep);
            let mut shutting_down = false;

            loop {
                tokio::select! {
                    biased;
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow_and_update() {
                            shutting_down = true;
                            break;
                        }
                    }
                    _ = &mut sleep => {
                        break;
                    }
                    maybe_more = reload_rx.recv() => {
                        match maybe_more {
                            Some(()) => {
                                let next_deadline = (tokio::time::Instant::now() + debounce_window)
                                    .min(max_deadline);
                                sleep.as_mut().reset(next_deadline);
                            }
                            None => {
                                shutting_down = true;
                                break;
                            }
                        }
                    }
                }
            }

            if shutting_down {
                break;
            }
            while reload_rx.try_recv().is_ok() {}

            let _ = coordinator.reload(ReloadTrigger::K8s).await;
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    use axum::body::Body;
    use axum::extract::{Path as AxumPath, Query, State};
    use axum::http::HeaderMap;
    use axum::response::{IntoResponse, Response};
    use axum::routing::get;
    use axum::{Json, Router};
    use bytes::Bytes;
    use rcgen::{
        BasicConstraints, CertificateParams, DistinguishedName, ExtendedKeyUsagePurpose, Ia5String,
        IsCa, KeyPair, KeyUsagePurpose, SanType,
    };
    use serde_json::json;
    use tempfile::TempDir;
    use tokio_rustls::rustls::pki_types::PrivateKeyDer;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use crate::auth::serve_tls_with_shutdown;
    use crate::guard::{Action, OnError, SdpAction};
    use crate::ledger::{InMemoryLedger, LedgerHandle, LedgerStore};
    use crate::rbac::Effect;
    use crate::telemetry::GatewayMetrics;

    fn init_crypto() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }

    fn test_ledger() -> LedgerHandle {
        LedgerHandle::spawn(
            Arc::new(InMemoryLedger::default()) as Arc<dyn LedgerStore>,
            64,
        )
    }

    fn k8s_test_config(
        dir: &Path,
        api_url: &str,
        ca_path: &Path,
        token_path: &Path,
        namespace: Option<&str>,
    ) -> Config {
        let mut env = HashMap::from([
            ("DASHSCOPE_API_KEY".to_string(), "sk-qwen".to_string()),
            ("OPENAI_API_KEY".to_string(), "sk-openai".to_string()),
            ("TYPESAFE_API_KEY".to_string(), "sk-jev".to_string()),
            ("ERP_SECRET_TOKEN".to_string(), "erp-tok-123".to_string()),
            ("SYNAPSE_K8S_WATCH".to_string(), "true".to_string()),
            ("SYNAPSE_K8S_API_URL".to_string(), api_url.to_string()),
            (
                "SYNAPSE_K8S_CA_PATH".to_string(),
                ca_path.display().to_string(),
            ),
            (
                "SYNAPSE_K8S_TOKEN_PATH".to_string(),
                token_path.display().to_string(),
            ),
            ("SYNAPSE_GUARDRAILS".to_string(), "optional".to_string()),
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
        if let Some(ns) = namespace {
            env.insert("SYNAPSE_K8S_NAMESPACE".to_string(), ns.to_string());
        }
        Config::from_env_map(&env).unwrap()
    }

    #[test]
    fn all_five_crd_specs_support_camelcase_and_snake_case_and_reject_unknown_fields() {
        let store = K8sResourceStore::new();
        let env = HashMap::from([("MCP_TOKEN".to_string(), "mcp-live-secret".to_string())]);

        // 1a. SynapseRoute (camelCase Jev + aiTaskType)
        store.upsert(
            CrdKind::Route,
            "prod".into(),
            "auto-route".into(),
            json!({
                "alias": "  auto  ",
                "policy": "enterprise",
                "aiTaskType": "reasoning",
                "strategy": "jev",
                "jevRouter": {
                    "defaultTier": "easy",
                    "timeoutMs": 450,
                    "minConfidence": 0.55,
                    "reasoningThreshold": 0.75
                },
                "tiers": [
                    {
                        "name": "easy",
                        "description": "routine tasks",
                        "effort": "low",
                        "legs": [{ "provider": "qwen", "model": "qwen-plus" }]
                    },
                    {
                        "name": "hard",
                        "description": "complex proofs",
                        "effort": "high",
                        "legs": [{ "provider": "openai", "model": "gpt-4o" }]
                    }
                ]
            }),
        );
        // 1b. SynapseRoute (snake_case static + metadata.name fallback)
        store.upsert(
            CrdKind::Route,
            "prod".into(),
            "fast-chat".into(),
            json!({
                "ai_task_type": "conversation",
                "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }]
            }),
        );
        // 1c. SynapseRoute (embedding)
        store.upsert(
            CrdKind::Route,
            "prod".into(),
            "embed-default".into(),
            json!({
                "embedding": {
                    "dimensions": 1536,
                    "policy": "enterprise",
                    "legs": [{ "provider": "openai", "model": "text-embedding-3-small" }]
                }
            }),
        );

        // 2. SynapseGuardrailPolicy (camelCase + snake_case)
        store.upsert(
            CrdKind::GuardrailPolicy,
            "prod".into(),
            "enterprise".into(),
            json!({
                "mode": "observe",
                "scanners": ["secrets", { "type": "token_limit", "maxChars": 8192 }],
                "outputScanners": [{ "type": "pii", "action": "mask" }],
                "outputHoldbackChars": 128,
                "classifier": {
                    "route": "fast-chat",
                    "onError": "block",
                    "questions": {
                        "inj": { "instructions": "injection?", "threshold": 0.85, "action": "block" }
                    }
                },
                "modelArmor": {
                    "template": "t-enterprise",
                    "sdpAction": "mask",
                    "onError": "block",
                    "timeoutMs": 3000,
                    "streamChunkChars": 512
                }
            }),
        );
        store.upsert(
            CrdKind::GuardrailPolicy,
            "prod".into(),
            "snake-guard-obj".into(),
            json!({
                "policy": "snake-guard",
                "scanners": [{ "type": "token_limit", "max_chars": 4096 }],
                "output_scanners": ["secrets"],
                "output_holdback_chars": 64
            }),
        );

        // 3. SynapseAccessPolicy (deterministic (namespace, name) order + empty rules allowed)
        store.upsert(
            CrdKind::AccessPolicy,
            "team-b".into(),
            "second-policy".into(),
            json!({
                "rules": [{
                    "name": "rule-b",
                    "effect": "deny",
                    "a2aAgents": ["agent-*"]
                }]
            }),
        );
        store.upsert(
            CrdKind::AccessPolicy,
            "team-a".into(),
            "empty-policy".into(),
            json!({ "rules": [] }),
        );
        store.upsert(
            CrdKind::AccessPolicy,
            "team-a".into(),
            "first-policy".into(),
            json!({
                "rules": [{
                    "name": "rule-a",
                    "effect": "allow",
                    "a2a_agents": ["invoice-agent"],
                    "mcp": [{ "server": "erp", "tools": ["get_*"] }]
                }]
            }),
        );

        // 4. SynapseMcpServer
        store.upsert(
            CrdKind::McpServer,
            "prod".into(),
            "erp-mcp".into(),
            json!({
                "name": "erp",
                "url": "https://erp.internal/mcp",
                "policy": "enterprise",
                "headers": {
                    "Authorization": "Bearer ${MCP_TOKEN}"
                }
            }),
        );

        // 5a. SynapseA2aAgent (inline card, camelCase)
        store.upsert(
            CrdKind::A2aAgent,
            "prod".into(),
            "invoice-agent".into(),
            json!({
                "name": "Invoice Agent",
                "description": "Processes invoices",
                "endpointUrl": "https://agents.internal/invoice",
                "tags": ["finance"],
                "policy": "enterprise",
                "requiresApproval": true,
                "card": {
                    "name": "Invoice Agent",
                    "url": "https://agents.internal/invoice",
                    "version": "1.0.0",
                    "skills": []
                }
            }),
        );
        // 5b. SynapseA2aAgent (seed card omitted -> synthesized /.well-known/agent.json, snake_case)
        store.upsert(
            CrdKind::A2aAgent,
            "prod".into(),
            "seed-agent-cr".into(),
            json!({
                "id": "seed-agent",
                "name": "Seed Agent",
                "endpoint_url": "https://agents.internal/seed/"
            }),
        );

        // 6. SynapseQuotaPolicy (camelCase + snake_case + deterministic (namespace, name) order)
        store.upsert(
            CrdKind::QuotaPolicy,
            "team-b".into(),
            "second-quota".into(),
            json!({
                "rules": [{
                    "name": "quota-b",
                    "scope_by": "agent",
                    "surfaces": ["mcp", "a2a"],
                    "agents": ["spiffe://prod.acme/*"],
                    "mcp_servers": ["erp*"],
                    "a2a_agents": ["invoice-*"],
                    "requests_per_minute": 60,
                    "burst_requests": 10,
                    "max_concurrent": 4,
                    "hourly_usd": 5.0,
                    "daily_usd": 25.0,
                    "monthly_usd": 500.0
                }]
            }),
        );
        store.upsert(
            CrdKind::QuotaPolicy,
            "team-a".into(),
            "empty-quota".into(),
            json!({ "rules": [] }),
        );
        store.upsert(
            CrdKind::QuotaPolicy,
            "team-a".into(),
            "first-quota".into(),
            json!({
                "rules": [{
                    "name": "quota-a",
                    "scopeBy": "tenant",
                    "surfaces": ["model", "mcp", "a2a"],
                    "tenants": ["acme"],
                    "users": ["alice"],
                    "routes": ["fast-*"],
                    "mcpServers": ["erp"],
                    "a2aAgents": ["invoice-agent"],
                    "requestsPerMinute": 120,
                    "burstRequests": 150,
                    "maxConcurrent": 16,
                    "tokensPerMinute": 200000,
                    "burstTokens": 250000,
                    "hourlyUsd": 10.0,
                    "dailyUsd": 100.0,
                    "monthlyUsd": 1500.0
                }]
            }),
        );

        let overlay = store.build_overlay(&env).unwrap();
        assert_eq!(overlay.routes.len(), 2);
        assert!(overlay.routes.contains_key("auto"));
        assert!(overlay.routes.contains_key("fast-chat"));
        assert_eq!(overlay.embed_routes.len(), 1);
        assert_eq!(overlay.embed_routes["embed-default"].dimensions, 1536);
        assert_eq!(overlay.ai_task_types["auto"], "reasoning");
        assert_eq!(overlay.ai_task_types["fast-chat"], "conversation");

        let gp = &overlay.guardrail_policies["enterprise"];
        assert_eq!(gp.mode, PolicyMode::Observe);
        assert_eq!(gp.output_holdback_chars, 128);
        let cl = gp.classifier.as_ref().unwrap();
        assert_eq!(cl.on_error, OnError::Block);
        assert_eq!(cl.questions["inj"].action, Some(Action::Block));
        let ma = gp.model_armor.as_ref().unwrap();
        assert_eq!(ma.sdp_action, SdpAction::Mask);
        assert_eq!(
            overlay.guardrail_policies["snake-guard"].output_holdback_chars,
            64
        );

        // Deterministic (namespace, name) rule ordering: ("team-a", "first-policy") before ("team-b", "second-policy")
        assert_eq!(overlay.access_rules.len(), 2);
        assert_eq!(overlay.access_rules[0].name.as_deref(), Some("rule-a"));
        assert_eq!(overlay.access_rules[0].effect, Effect::Allow);
        assert_eq!(overlay.access_rules[1].name.as_deref(), Some("rule-b"));
        assert_eq!(overlay.access_rules[1].effect, Effect::Deny);

        assert!(overlay.has_quota_policy);
        assert_eq!(overlay.quota_rules.len(), 2);
        assert_eq!(overlay.quota_rules[0].name, "quota-a");
        assert_eq!(overlay.quota_rules[0].requests_per_minute, Some(120));
        assert_eq!(overlay.quota_rules[0].burst_requests, Some(150));
        assert_eq!(overlay.quota_rules[0].max_concurrent, Some(16));
        assert_eq!(overlay.quota_rules[0].tokens_per_minute, Some(200_000));
        assert_eq!(overlay.quota_rules[0].burst_tokens, Some(250_000));
        assert_eq!(overlay.quota_rules[0].daily_usd, Some(100.0));
        assert_eq!(overlay.quota_rules[1].name, "quota-b");
        assert_eq!(
            overlay.quota_rules[1].scope_by,
            crate::quotas::QuotaScope::Agent
        );
        assert_eq!(overlay.quota_rules[1].monthly_usd, Some(500.0));

        let mcp = &overlay.mcp_servers["erp"];
        assert_eq!(mcp.headers["Authorization"], "Bearer mcp-live-secret");

        match overlay.a2a_agents.get("invoice-agent") {
            Some(DeclarativeA2aEntry::Inline(reg)) => {
                assert!(
                    reg.requires_approval,
                    "spec.requiresApproval=true must thread through to the \
                     declarative A2aRegistration"
                );
            }
            other => panic!("expected an Inline entry for invoice-agent, got {other:?}"),
        }
        match overlay.a2a_agents.get("seed-agent") {
            Some(DeclarativeA2aEntry::Seed(seed)) => {
                assert_eq!(
                    seed.card_url,
                    "https://agents.internal/seed/.well-known/agent.json"
                );
            }
            other => panic!("expected Seed entry, got {other:?}"),
        }

        // Unknown fields are strictly rejected across all 6 CRD kinds!
        for (kind, bad_spec) in [
            (
                CrdKind::Route,
                json!({ "legs": [{ "provider": "openai", "model": "gpt-4o" }], "unknownField": 1 }),
            ),
            (
                CrdKind::Route,
                json!({ "legs": [{ "provider": "openai", "model": "gpt-4o", "bogusLeg": true }] }),
            ),
            (
                CrdKind::GuardrailPolicy,
                json!({ "scanners": ["secrets"], "bogusGuard": true }),
            ),
            (
                CrdKind::AccessPolicy,
                json!({ "rules": [], "bogusRbac": true }),
            ),
            (
                CrdKind::McpServer,
                json!({ "url": "https://erp.internal/mcp", "bogusMcp": true }),
            ),
            (
                CrdKind::A2aAgent,
                json!({ "name": "A", "endpointUrl": "https://a.internal", "bogusA2a": true }),
            ),
            (
                CrdKind::QuotaPolicy,
                json!({ "rules": [], "bogusQuota": true }),
            ),
            (
                CrdKind::QuotaPolicy,
                json!({ "rules": [{ "name": "q1", "requestsPerMinute": 10, "bogusRuleKey": true }] }),
            ),
        ] {
            let bad_store = K8sResourceStore::new();
            bad_store.upsert(kind, "default".into(), "bad-obj".into(), bad_spec);
            let err = bad_store.build_overlay(&env).unwrap_err();
            let msg = format!("{err:#}");
            assert!(
                msg.contains("unknown field"),
                "expected unknown field error for {kind}, got: {msg}"
            );
        }
    }

    #[test]
    fn synapse_route_rejects_mutually_exclusive_chat_and_embedding_fields() {
        let base_emb = json!({
            "dimensions": 768,
            "legs": [{ "provider": "openai", "model": "text-embedding-3-small" }]
        });
        let forbidden_combinations = [
            json!({
                "embedding": base_emb,
                "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }]
            }),
            json!({
                "embedding": base_emb,
                "strategy": "static"
            }),
            json!({
                "embedding": base_emb,
                "jevRouter": { "defaultTier": "easy" }
            }),
            json!({
                "embedding": base_emb,
                "tiers": [{
                    "name": "easy",
                    "description": "easy",
                    "effort": "low",
                    "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }]
                }]
            }),
            json!({
                "embedding": base_emb,
                "aiTaskType": "extraction"
            }),
        ];

        for bad in forbidden_combinations {
            let store = K8sResourceStore::new();
            store.upsert(CrdKind::Route, "default".into(), "mixed".into(), bad);
            let err = format!("{:#}", store.build_overlay(&HashMap::new()).unwrap_err());
            assert!(
                err.contains("mutually exclusive"),
                "expected mutual-exclusion error, got: {err}"
            );
        }
    }

    #[test]
    fn mcp_server_spec_redacts_secrets_in_debug_and_serde_errors() {
        let secret = "sk-top-secret-header-token-999";
        let spec = SynapseMcpServerSpec {
            name: Some("erp".into()),
            url: "https://erp.internal/mcp".into(),
            policy: None,
            headers: HashMap::from([("Authorization".into(), format!("Bearer {secret}"))]),
        };
        let dbg = format!("{spec:?}");
        assert!(!dbg.contains(secret), "Debug leaked secret: {dbg}");
        assert!(dbg.contains("[REDACTED]"), "expected [REDACTED] in: {dbg}");

        let store = K8sResourceStore::new();
        store.upsert(
            CrdKind::McpServer,
            "prod".into(),
            "erp".into(),
            json!({
                "url": "https://erp.internal/mcp",
                "headers": format!("Bearer {secret}")
            }),
        );
        let store_dbg = format!("{store:?}");
        assert!(
            !store_dbg.contains(secret),
            "K8sResourceStore Debug leaked secret: {store_dbg}"
        );

        let err = format!("{:#}", store.build_overlay(&HashMap::new()).unwrap_err());
        assert!(
            !err.contains(secret),
            "serde error leaked secret header literal: {err}"
        );
        assert!(
            err.contains("[REDACTED]"),
            "expected redacted string placeholder in: {err}"
        );
    }

    #[test]
    fn cross_namespace_conflicts_fail_naming_both_crd_objects() {
        // 1. Duplicate SynapseRoute alias across namespaces (including chat vs embedding)
        let route_store = K8sResourceStore::new();
        route_store.upsert(
            CrdKind::Route,
            "ns-alpha".into(),
            "route-one".into(),
            json!({
                "alias": "shared-model",
                "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }]
            }),
        );
        route_store.upsert(
            CrdKind::Route,
            "ns-beta".into(),
            "route-two".into(),
            json!({
                "alias": "shared-model",
                "embedding": {
                    "dimensions": 768,
                    "legs": [{ "provider": "openai", "model": "text-embedding-3-small" }]
                }
            }),
        );
        let err = format!(
            "{:#}",
            route_store.build_overlay(&HashMap::new()).unwrap_err()
        );
        assert!(err.contains("ns-alpha/route-one"), "got: {err}");
        assert!(err.contains("ns-beta/route-two"), "got: {err}");

        // 2. Duplicate SynapseGuardrailPolicy
        let guard_store = K8sResourceStore::new();
        guard_store.upsert(
            CrdKind::GuardrailPolicy,
            "ns-1".into(),
            "strict".into(),
            json!({ "scanners": ["secrets"] }),
        );
        guard_store.upsert(
            CrdKind::GuardrailPolicy,
            "ns-2".into(),
            "custom-name".into(),
            json!({ "policy": "strict", "scanners": ["pii"] }),
        );
        let err = format!(
            "{:#}",
            guard_store.build_overlay(&HashMap::new()).unwrap_err()
        );
        assert!(
            err.contains("ns-1/strict") && err.contains("ns-2/custom-name"),
            "got: {err}"
        );

        // 3. Duplicate SynapseMcpServer
        let mcp_store = K8sResourceStore::new();
        mcp_store.upsert(
            CrdKind::McpServer,
            "ns-1".into(),
            "erp".into(),
            json!({ "url": "https://erp1.internal/mcp" }),
        );
        mcp_store.upsert(
            CrdKind::McpServer,
            "ns-2".into(),
            "erp".into(),
            json!({ "url": "https://erp2.internal/mcp" }),
        );
        let err = format!(
            "{:#}",
            mcp_store.build_overlay(&HashMap::new()).unwrap_err()
        );
        assert!(
            err.contains("ns-1/erp") && err.contains("ns-2/erp"),
            "got: {err}"
        );

        // 4. Duplicate SynapseA2aAgent
        let a2a_store = K8sResourceStore::new();
        a2a_store.upsert(
            CrdKind::A2aAgent,
            "ns-1".into(),
            "bot".into(),
            json!({ "name": "B1", "endpointUrl": "https://b1.internal" }),
        );
        a2a_store.upsert(
            CrdKind::A2aAgent,
            "ns-2".into(),
            "bot-two".into(),
            json!({ "id": "bot", "name": "B2", "endpointUrl": "https://b2.internal" }),
        );
        let err = format!(
            "{:#}",
            a2a_store.build_overlay(&HashMap::new()).unwrap_err()
        );
        assert!(
            err.contains("ns-1/bot") && err.contains("ns-2/bot-two"),
            "got: {err}"
        );

        // 5. Duplicate SynapseQuotaPolicy rule name (both cross-namespace and intra-CRD)
        let quota_store = K8sResourceStore::new();
        quota_store.upsert(
            CrdKind::QuotaPolicy,
            "ns-alpha".into(),
            "quota-one".into(),
            json!({
                "rules": [{ "name": "shared-limit", "requestsPerMinute": 60 }]
            }),
        );
        quota_store.upsert(
            CrdKind::QuotaPolicy,
            "ns-beta".into(),
            "quota-two".into(),
            json!({
                "rules": [{ "name": "shared-limit", "dailyUsd": 10.0 }]
            }),
        );
        let err = format!(
            "{:#}",
            quota_store.build_overlay(&HashMap::new()).unwrap_err()
        );
        assert!(
            err.contains("ns-alpha/quota-one") && err.contains("ns-beta/quota-two"),
            "got: {err}"
        );

        let intra_quota_store = K8sResourceStore::new();
        intra_quota_store.upsert(
            CrdKind::QuotaPolicy,
            "ns-alpha".into(),
            "quota-dup".into(),
            json!({
                "rules": [
                    { "name": "dup-rule", "requestsPerMinute": 60 },
                    { "name": "dup-rule", "dailyUsd": 5.0 }
                ]
            }),
        );
        let intra_err = format!(
            "{:#}",
            intra_quota_store
                .build_overlay(&HashMap::new())
                .unwrap_err()
        );
        assert!(
            intra_err.contains("ns-alpha/quota-dup") && intra_err.contains("dup-rule"),
            "got: {intra_err}"
        );
    }

    #[test]
    fn namespace_dns1123_validation_and_watch_scope_resolution() {
        for good in ["default", "a", "synapse-prod-01", &"x".repeat(63)] {
            assert_eq!(validate_dns1123_label(good).unwrap(), good);
        }
        for bad in [
            "",
            "*",
            "Default",
            "../kube-system",
            "ns/evil",
            "-leading",
            "trailing-",
            "under_score",
            "dot.name",
            &"x".repeat(64),
        ] {
            assert!(
                validate_dns1123_label(bad).is_err(),
                "expected invalid DNS-1123 namespace {bad:?}"
            );
        }

        let dir = TempDir::new().unwrap();
        let ca_path = dir.path().join("ca.crt");
        let tok_path = dir.path().join("token");
        let ns_file = dir.path().join("namespace");

        // AllNamespaces when "*"
        let star_cfg = k8s_test_config(
            dir.path(),
            "http://127.0.0.1:8001",
            &ca_path,
            &tok_path,
            Some("*"),
        );
        assert_eq!(
            WatchScope::from_config_with_ns_file(&star_cfg, &ns_file).unwrap(),
            WatchScope::AllNamespaces
        );

        // Falls back to "default" when neither env nor SA namespace file is present
        let unset_cfg = k8s_test_config(
            dir.path(),
            "http://127.0.0.1:8001",
            &ca_path,
            &tok_path,
            None,
        );
        assert_eq!(
            WatchScope::from_config_with_ns_file(&unset_cfg, &ns_file).unwrap(),
            WatchScope::Namespaced("default".to_string())
        );

        // Reads and trims SA namespace file when present
        std::fs::write(&ns_file, "  fin-workloads \n").unwrap();
        assert_eq!(
            WatchScope::from_config_with_ns_file(&unset_cfg, &ns_file).unwrap(),
            WatchScope::Namespaced("fin-workloads".to_string())
        );

        // Rejects path-traversal in SA namespace file or explicit SYNAPSE_K8S_NAMESPACE
        std::fs::write(&ns_file, "../kube-system\n").unwrap();
        assert!(WatchScope::from_config_with_ns_file(&unset_cfg, &ns_file).is_err());

        let traversal_cfg = k8s_test_config(
            dir.path(),
            "http://127.0.0.1:8001",
            &ca_path,
            &tok_path,
            Some("../kube-system"),
        );
        assert!(WatchScope::from_config_with_ns_file(&traversal_cfg, &ns_file).is_err());
    }

    type MockListEntry = Option<(String, Vec<Value>)>;
    type MockWatchTx = mpsc::UnboundedSender<Result<Bytes, std::io::Error>>;

    struct MockK8sState {
        expected_token: RwLock<String>,
        lists: RwLock<HashMap<String, MockListEntry>>,
        watch_streams: RwLock<HashMap<String, Vec<MockWatchTx>>>,
        observed_watch_rvs: RwLock<HashMap<String, Vec<String>>>,
    }

    impl MockK8sState {
        fn new(initial_token: &str) -> Arc<Self> {
            Arc::new(Self {
                expected_token: RwLock::new(initial_token.to_string()),
                lists: RwLock::new(HashMap::new()),
                watch_streams: RwLock::new(HashMap::new()),
                observed_watch_rvs: RwLock::new(HashMap::new()),
            })
        }

        fn set_list(&self, plural: &str, rv: &str, items: Vec<Value>) {
            self.lists
                .write()
                .insert(plural.to_string(), Some((rv.to_string(), items)));
        }

        fn set_not_installed(&self, plural: &str) {
            self.lists.write().insert(plural.to_string(), None);
        }

        fn push_watch_event(&self, plural: &str, event: &Value) {
            let mut line = serde_json::to_vec(event).unwrap();
            line.push(b'\n');
            let bytes = Bytes::from(line);
            let mut guard = self.watch_streams.write();
            if let Some(senders) = guard.get_mut(plural) {
                senders.retain(|tx| tx.send(Ok(bytes.clone())).is_ok());
            }
        }

        fn active_watcher_count(&self, plural: &str) -> usize {
            self.watch_streams
                .read()
                .get(plural)
                .map_or(0, |v| v.iter().filter(|tx| !tx.is_closed()).count())
        }
    }

    #[derive(Deserialize, Default)]
    struct WatchQueryParams {
        #[serde(default)]
        watch: Option<String>,
        #[serde(default, rename = "resourceVersion")]
        resource_version: Option<String>,
    }

    async fn mock_k8s_collection_handler(
        State(state): State<Arc<MockK8sState>>,
        AxumPath((ns, plural)): AxumPath<(String, String)>,
        Query(q): Query<WatchQueryParams>,
        headers: HeaderMap,
    ) -> Response {
        assert_eq!(ns, "synapse-ns");
        let expected_auth = format!("Bearer {}", state.expected_token.read().as_str());
        let got_auth = headers
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        if got_auth != expected_auth {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "kind": "Status", "status": "Failure", "code": 401 })),
            )
                .into_response();
        }

        if q.watch.as_deref() == Some("true") {
            let rv = q.resource_version.unwrap_or_default();
            state
                .observed_watch_rvs
                .write()
                .entry(plural.clone())
                .or_default()
                .push(rv);

            let is_installed = state
                .lists
                .read()
                .get(&plural)
                .and_then(Option::as_ref)
                .is_some();
            if !is_installed {
                return StatusCode::NOT_FOUND.into_response();
            }

            let (tx, rx) = mpsc::unbounded_channel::<Result<Bytes, std::io::Error>>();
            state
                .watch_streams
                .write()
                .entry(plural)
                .or_default()
                .push(tx);
            let stream = futures::stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            });
            return (
                StatusCode::OK,
                [("content-type", "application/json")],
                Body::from_stream(stream),
            )
                .into_response();
        }

        let maybe_list = state.lists.read().get(&plural).cloned().flatten();
        match maybe_list {
            None => StatusCode::NOT_FOUND.into_response(),
            Some((rv, items)) => (
                StatusCode::OK,
                Json(json!({
                    "apiVersion": "synapse.sustentabilitas.io/v1alpha1",
                    "metadata": { "resourceVersion": rv },
                    "items": items
                })),
            )
                .into_response(),
        }
    }

    fn build_self_signed_https_material(ca_pem_out: &Path) -> Arc<rustls::ServerConfig> {
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let mut ca_dn = DistinguishedName::new();
        ca_dn.push(rcgen::DnType::CommonName, "synapse-k8s-mock-ca");
        ca_params.distinguished_name = ca_dn;
        let ca_key = KeyPair::generate().unwrap();
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();
        std::fs::write(ca_pem_out, ca_cert.pem()).unwrap();

        let mut srv_params = CertificateParams::default();
        srv_params.subject_alt_names = vec![
            SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            SanType::DnsName(Ia5String::try_from("localhost").unwrap()),
        ];
        srv_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        srv_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let srv_key = KeyPair::generate().unwrap();
        let srv_cert = srv_params.signed_by(&srv_key, &ca_cert, &ca_key).unwrap();

        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut tls_cfg = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(srv_cert.der().to_vec())],
                PrivateKeyDer::try_from(srv_key.serialize_der()).unwrap(),
            )
            .unwrap();
        tls_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Arc::new(tls_cfg)
    }

    async fn wait_until<F, Fut>(desc: &str, mut cond: F)
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if cond().await {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for condition: {desc}"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    #[tokio::test]
    async fn https_k8s_controller_rotates_token_streams_watch_events_recovers_broken_crd_and_relists_on_410(
    ) {
        init_crypto();
        let dir = TempDir::new().unwrap();
        let ca_path = dir.path().join("ca.crt");
        let token_path = dir.path().join("token");
        std::fs::write(&token_path, "  initial-k8s-token-v1 \n").unwrap();

        // Mock A2A card endpoint for Seed A2A CRD verification
        let card_srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/.well-known/agent.json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "name": "Seeded K8s Agent",
                "description": "Fetched over HTTP",
                "url": card_srv.uri(),
                "version": "1.0.0",
                "skills": []
            })))
            .mount(&card_srv)
            .await;

        let mock_state = MockK8sState::new("initial-k8s-token-v1");
        let route_base_obj = json!({
            "metadata": {
                "name": "crd-chat",
                "namespace": "synapse-ns",
                "resourceVersion": "10"
            },
            "spec": {
                "policy": "crd-strict",
                "aiTaskType": "conversation",
                "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }]
            }
        });
        mock_state.set_list("synapseroutes", "10", vec![route_base_obj.clone()]);
        mock_state.set_list(
            "synapseguardrailpolicies",
            "10",
            vec![json!({
                "metadata": { "name": "crd-strict", "namespace": "synapse-ns", "resourceVersion": "10" },
                "spec": { "scanners": ["secrets"] }
            })],
        );
        // Simulate uninstalled SynapseAccessPolicy CRD at boot -> 404 Not Found treated as empty!
        mock_state.set_not_installed("synapseaccesspolicies");
        mock_state.set_list(
            "synapsemcpservers",
            "10",
            vec![json!({
                "metadata": { "name": "crd-erp", "namespace": "synapse-ns", "resourceVersion": "10" },
                "spec": {
                    "url": "https://erp.internal/mcp",
                    "policy": "crd-strict",
                    "headers": { "Authorization": "Bearer ${ERP_SECRET_TOKEN}" }
                }
            })],
        );
        mock_state.set_list(
            "synapsea2aagents",
            "10",
            vec![json!({
                "metadata": { "name": "crd-agent", "namespace": "synapse-ns", "resourceVersion": "10" },
                "spec": {
                    "name": "CRD Seed Agent",
                    "endpointUrl": card_srv.uri(),
                    "policy": "crd-strict"
                }
            })],
        );

        let tls_server_cfg = build_self_signed_https_material(&ca_path);
        let k8s_router = Router::new()
            .route(
                "/apis/synapse.sustentabilitas.io/v1alpha1/namespaces/{ns}/{plural}",
                get(mock_k8s_collection_handler),
            )
            .with_state(Arc::clone(&mock_state));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (srv_shutdown_tx, srv_shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let srv_handle = tokio::spawn(async move {
            let _ = serve_tls_with_shutdown(listener, tls_server_cfg, k8s_router, async move {
                let _ = srv_shutdown_rx.await;
            })
            .await;
        });

        let api_url = format!("https://127.0.0.1:{}", addr.port());
        let config = k8s_test_config(
            dir.path(),
            &api_url,
            &ca_path,
            &token_path,
            Some("synapse-ns"),
        );

        let client = K8sClient::from_config(&config).unwrap();
        let store = Arc::new(K8sResourceStore::new());
        let controller = K8sController::with_options(
            client,
            Arc::clone(&store),
            K8sControllerOptions {
                debounce_window: Duration::from_millis(20),
                initial_backoff: Duration::from_millis(25),
                max_backoff: Duration::from_millis(80),
                watch_timeout_secs: 290,
            },
        );

        // 1. Initial sync_all succeeds over HTTPS (including 404 on synapseaccesspolicies)
        controller.sync_all().await.unwrap();
        assert_eq!(
            controller.resource_version_of(CrdKind::Route).as_deref(),
            Some("10")
        );
        assert_eq!(controller.resource_version_of(CrdKind::AccessPolicy), None);

        let coordinator = ReloadCoordinator::bootstrap(
            config,
            test_ledger(),
            GatewayMetrics::noop(),
            Some(store.clone() as Arc<dyn OverlaySource>),
        )
        .await
        .unwrap();

        let snap1 = coordinator.gateway().snapshot();
        assert_eq!(snap1.revision, 1);
        assert_eq!(
            snap1.routes().legs("crd-chat").unwrap()[0].model,
            "gpt-4o-mini"
        );
        assert_eq!(snap1.ai_task_types().resolve("crd-chat"), "conversation");
        assert_eq!(coordinator.mcp_registry().list().len(), 1);
        assert_eq!(coordinator.a2a_registry().list().len(), 1);

        // 2. Rotate projected ServiceAccount Bearer token BEFORE spawning watchers!
        *mock_state.expected_token.write() = "rotated-k8s-token-v2".to_string();
        std::fs::write(&token_path, "rotated-k8s-token-v2\n").unwrap();

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handles = controller.spawn_watchers(Arc::clone(&coordinator), shutdown_rx);
        assert_eq!(handles.len(), 7);

        wait_until(
            "synapseroutes watch stream connected with rotated token",
            || async { mock_state.active_watcher_count("synapseroutes") >= 1 },
        )
        .await;

        // 3. Stream ADDED event -> revision 2
        mock_state.push_watch_event(
            "synapseroutes",
            &json!({
                "type": "ADDED",
                "object": {
                    "metadata": {
                        "name": "live-route",
                        "namespace": "synapse-ns",
                        "resourceVersion": "11"
                    },
                    "spec": {
                        "legs": [{ "provider": "qwen", "model": "qwen-plus" }]
                    }
                }
            }),
        );
        wait_until("ADDED live-route committed", || {
            let gw = Arc::clone(coordinator.gateway());
            async move { gw.snapshot().routes().legs("live-route").is_some() }
        })
        .await;
        assert_eq!(coordinator.gateway().revision(), 2);
        assert_eq!(
            coordinator
                .gateway()
                .snapshot()
                .routes()
                .legs("live-route")
                .unwrap()[0]
                .model,
            "qwen-plus"
        );

        // 4. Stream MODIFIED event -> revision 3
        mock_state.push_watch_event(
            "synapseroutes",
            &json!({
                "type": "MODIFIED",
                "object": {
                    "metadata": {
                        "name": "live-route",
                        "namespace": "synapse-ns",
                        "resourceVersion": "12"
                    },
                    "spec": {
                        "legs": [{ "provider": "qwen", "model": "qwen-max" }]
                    }
                }
            }),
        );
        wait_until("MODIFIED live-route committed", || {
            let gw = Arc::clone(coordinator.gateway());
            async move {
                gw.snapshot()
                    .routes()
                    .legs("live-route")
                    .is_some_and(|l| l[0].model == "qwen-max")
            }
        })
        .await;
        let rev_after_modify = coordinator.gateway().revision();
        assert_eq!(rev_after_modify, 3);

        // 5. Stream BOOKMARK event -> updates resourceVersion without triggering reload
        mock_state.push_watch_event(
            "synapseroutes",
            &json!({
                "type": "BOOKMARK",
                "object": {
                    "metadata": { "resourceVersion": "13" }
                }
            }),
        );
        wait_until("BOOKMARK updates resourceVersion to 13", || {
            let ctrl = Arc::clone(&controller);
            async move { ctrl.resource_version_of(CrdKind::Route).as_deref() == Some("13") }
        })
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(coordinator.gateway().revision(), rev_after_modify);

        // 6. Stream malformed CRD -> rejected all-or-nothing (active snapshot untouched, last_error set!)
        mock_state.push_watch_event(
            "synapseroutes",
            &json!({
                "type": "ADDED",
                "object": {
                    "metadata": {
                        "name": "broken-route",
                        "namespace": "synapse-ns",
                        "resourceVersion": "14"
                    },
                    "spec": {
                        "bogusField": true
                    }
                }
            }),
        );
        wait_until("broken-route populates last_error", || {
            let coord = Arc::clone(&coordinator);
            async move { coord.status().await.last_error.is_some() }
        })
        .await;
        let err_status = coordinator.status().await;
        assert_eq!(err_status.revision, rev_after_modify);
        assert!(
            err_status
                .last_error
                .as_deref()
                .unwrap_or_default()
                .contains("synapse-ns/broken-route"),
            "got last_error: {:?}",
            err_status.last_error
        );
        assert_eq!(
            coordinator
                .gateway()
                .snapshot()
                .routes()
                .legs("live-route")
                .unwrap()[0]
                .model,
            "qwen-max"
        );

        // 7. Stream DELETED for broken-route -> recovers cleanly, clearing last_error!
        mock_state.push_watch_event(
            "synapseroutes",
            &json!({
                "type": "DELETED",
                "object": {
                    "metadata": {
                        "name": "broken-route",
                        "namespace": "synapse-ns",
                        "resourceVersion": "15"
                    }
                }
            }),
        );
        wait_until(
            "DELETED broken-route recovers and clears last_error",
            || {
                let coord = Arc::clone(&coordinator);
                async move { coord.status().await.last_error.is_none() }
            },
        )
        .await;
        assert!(coordinator.gateway().revision() > rev_after_modify);

        // 8. Simulate 410 Gone after `live-route` was deleted while watch was stale ->
        //    full relist prunes `live-route` and reconnects at new resourceVersion "25"!
        mock_state.set_list("synapseroutes", "25", vec![route_base_obj]);
        mock_state.push_watch_event(
            "synapseroutes",
            &json!({
                "type": "ERROR",
                "object": {
                    "kind": "Status",
                    "apiVersion": "v1",
                    "status": "Failure",
                    "reason": "Expired",
                    "code": 410
                }
            }),
        );
        wait_until("410 Gone triggers relist pruning live-route", || {
            let gw = Arc::clone(coordinator.gateway());
            let ctrl = Arc::clone(&controller);
            async move {
                gw.snapshot().routes().legs("live-route").is_none()
                    && ctrl.resource_version_of(CrdKind::Route).as_deref() == Some("25")
            }
        })
        .await;
        assert!(coordinator
            .gateway()
            .snapshot()
            .routes()
            .legs("crd-chat")
            .is_some());

        // 9. Clean shutdown stops all 7 watcher tasks promptly
        shutdown_tx.send(true).unwrap();
        for handle in handles {
            tokio::time::timeout(Duration::from_secs(2), handle)
                .await
                .expect("watcher task exited within 2s")
                .expect("watcher task did not panic");
        }

        let _ = srv_shutdown_tx.send(());
        let _ = srv_handle.await;
    }

    #[test]
    fn kubernetes_crd_and_rbac_manifests_are_present_and_least_privilege() {
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(Path::parent)
            .expect("workspace root");
        let crds_path = repo_root.join("deploy/kubernetes/crds/synapse-crds.yaml");
        let rbac_path = repo_root.join("deploy/kubernetes/rbac.yaml");

        let crds_raw = std::fs::read_to_string(&crds_path)
            .unwrap_or_else(|e| panic!("missing {}: {e}", crds_path.display()));
        let rbac_raw = std::fs::read_to_string(&rbac_path)
            .unwrap_or_else(|e| panic!("missing {}: {e}", rbac_path.display()));

        let docs: Vec<&str> = crds_raw
            .split("\n---\n")
            .filter(|d| !d.trim().is_empty())
            .collect();
        assert_eq!(
            docs.len(),
            6,
            "expected 6 CRD documents in synapse-crds.yaml"
        );

        for expected_crd in [
            "name: synapseroutes.synapse.sustentabilitas.io",
            "name: synapseguardrailpolicies.synapse.sustentabilitas.io",
            "name: synapseaccesspolicies.synapse.sustentabilitas.io",
            "name: synapsemcpservers.synapse.sustentabilitas.io",
            "name: synapsea2aagents.synapse.sustentabilitas.io",
            "name: synapsequotapolicies.synapse.sustentabilitas.io",
        ] {
            assert!(
                crds_raw.contains(expected_crd),
                "missing '{expected_crd}' in synapse-crds.yaml"
            );
        }
        for required_marker in [
            "apiVersion: apiextensions.k8s.io/v1",
            "kind: CustomResourceDefinition",
            "group: synapse.sustentabilitas.io",
            "name: v1alpha1",
            "scope: Namespaced",
            "openAPIV3Schema:",
            "type: object",
            "x-kubernetes-preserve-unknown-fields: true",
            "shortNames:",
        ] {
            assert!(
                crds_raw.contains(required_marker),
                "missing '{required_marker}' in synapse-crds.yaml"
            );
        }

        // Verify RBAC manifest grants only get/list/watch on Synapse CRDs and never secrets or write verbs.
        for marker in [
            "kind: ServiceAccount",
            "name: synapse-gateway",
            "kind: Role",
            "kind: RoleBinding",
            "kind: ClusterRole",
            "kind: ClusterRoleBinding",
            "synapse.sustentabilitas.io",
            "synapseroutes",
            "synapseguardrailpolicies",
            "synapseaccesspolicies",
            "synapsemcpservers",
            "synapsea2aagents",
            "synapsequotapolicies",
            "get",
            "list",
            "watch",
        ] {
            assert!(rbac_raw.contains(marker), "missing '{marker}' in rbac.yaml");
        }
        let uncommented_rbac: String = rbac_raw
            .lines()
            .filter(|l| !l.trim_start().starts_with('#'))
            .collect::<Vec<_>>()
            .join("\n")
            .to_ascii_lowercase();
        for forbidden in [
            "create",
            "update",
            "patch",
            "delete",
            "secrets",
            "configmaps",
        ] {
            assert!(
                !uncommented_rbac.contains(forbidden),
                "rbac.yaml must not grant '{forbidden}'"
            );
        }
    }

    #[tokio::test]
    async fn cluster_wide_http_proxy_mode_omits_absent_token_fails_on_403_and_redacts_bad_token() {
        init_crypto();
        let dir = TempDir::new().unwrap();
        let ca_path = dir.path().join("ca.crt");
        let absent_token = dir.path().join("missing-token");

        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(
                "/apis/synapse.sustentabilitas.io/v1alpha1/synapseroutes",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "metadata": { "resourceVersion": "7" },
                "items": [{
                    "metadata": { "name": "global-r1", "namespace": "team-x" },
                    "spec": { "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }] }
                }]
            })))
            .mount(&mock)
            .await;
        for plural in [
            "synapseguardrailpolicies",
            "synapseaccesspolicies",
            "synapsemcpservers",
            "synapsea2aagents",
            "synapsequotapolicies",
        ] {
            Mock::given(method("GET"))
                .and(path(format!(
                    "/apis/synapse.sustentabilitas.io/v1alpha1/{plural}"
                )))
                .respond_with(ResponseTemplate::new(404))
                .mount(&mock)
                .await;
        }

        let cfg = k8s_test_config(dir.path(), &mock.uri(), &ca_path, &absent_token, Some("*"));
        let ctrl = K8sController::from_config(&cfg).unwrap();
        assert_eq!(ctrl.client().scope(), &WatchScope::AllNamespaces);
        ctrl.sync_all().await.unwrap();
        assert_eq!(ctrl.store().len_of(CrdKind::Route), 1);

        // Malformed token with whitespace/CRLF must fail without echoing the secret token!
        let bad_tok_path = dir.path().join("bad-token");
        let secret_tok = "eyJhbGciOiJSUzI1NiJ9.super-secret-k8s-jwt";
        std::fs::write(&bad_tok_path, format!("{secret_tok}\r\nX-Injected: 1")).unwrap();
        let bad_cfg = k8s_test_config(dir.path(), &mock.uri(), &ca_path, &bad_tok_path, Some("*"));
        let bad_ctrl = K8sController::from_config(&bad_cfg).unwrap();
        let tok_err = format!("{:#}", bad_ctrl.sync_all().await.unwrap_err());
        assert!(
            !tok_err.contains(secret_tok),
            "token error leaked secret token: {tok_err}"
        );

        // Non-404 HTTP error (e.g. 403 Forbidden) fails sync_all fast!
        let forbidden_srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(
                "/apis/synapse.sustentabilitas.io/v1alpha1/synapseroutes",
            ))
            .respond_with(ResponseTemplate::new(403).set_body_string("RBAC: access denied"))
            .mount(&forbidden_srv)
            .await;
        let forbidden_cfg = k8s_test_config(
            dir.path(),
            &forbidden_srv.uri(),
            &ca_path,
            &absent_token,
            Some("*"),
        );
        let forbidden_ctrl = K8sController::from_config(&forbidden_cfg).unwrap();
        let err_403 = format!("{:#}", forbidden_ctrl.sync_all().await.unwrap_err());
        assert!(err_403.contains("403"), "expected 403 in error: {err_403}");
    }

    #[tokio::test]
    async fn empty_synapse_access_policy_crd_enforces_default_deny_and_relaxes_on_delete_in_optional_mode(
    ) {
        init_crypto();
        let dir = TempDir::new().unwrap();
        let ca_path = dir.path().join("ca.crt");
        let tok_path = dir.path().join("missing-token");
        let caller = crate::gateway::RequestCtx {
            agent_id: Some("spiffe://prod.acme/ns/fin/sa/bot".into()),
            user: Some("alice@acme.com".into()),
            scopes: vec!["mcp:erp:read".into(), "a2a:invoke".into()],
            ..Default::default()
        };

        // 1. Optional mode: absent access_policy.toml + single SynapseAccessPolicy CRD with `rules: []`
        //    MUST activate enforcing default-deny RBAC (`is_enforcing() == true`), denying MCP & A2A!
        let opt_store = Arc::new(K8sResourceStore::new());
        opt_store.upsert(
            CrdKind::AccessPolicy,
            "default".into(),
            "emergency-lockdown".into(),
            json!({ "rules": [] }),
        );
        let mut opt_cfg = k8s_test_config(
            dir.path(),
            "http://127.0.0.1:8001",
            &ca_path,
            &tok_path,
            None,
        );
        opt_cfg.access_policy_mode = crate::config::AccessPolicyMode::Optional;

        let opt_coord = ReloadCoordinator::bootstrap(
            opt_cfg,
            test_ledger(),
            GatewayMetrics::noop(),
            Some(opt_store.clone() as Arc<dyn OverlaySource>),
        )
        .await
        .unwrap();

        let snap_locked = opt_coord.gateway().snapshot();
        assert!(snap_locked.access_policy().is_enforcing());
        assert!(snap_locked.access_policy().rules().is_empty());
        assert!(!snap_locked
            .access_policy()
            .allows_mcp_server(&caller, "acme", "erp"));
        assert!(!snap_locked
            .access_policy()
            .allows_a2a_agent(&caller, "acme", "invoice-agent"));

        // Deleting that last SynapseAccessPolicy CRD in Optional mode returns to permissive (`is_enforcing() == false`).
        assert!(opt_store.remove(CrdKind::AccessPolicy, "default", "emergency-lockdown"));
        opt_coord.reload(ReloadTrigger::K8s).await.unwrap();
        let snap_relaxed = opt_coord.gateway().snapshot();
        assert!(!snap_relaxed.access_policy().is_enforcing());
        assert!(snap_relaxed
            .access_policy()
            .allows_mcp_server(&caller, "acme", "erp"));
        assert!(snap_relaxed
            .access_policy()
            .allows_a2a_agent(&caller, "acme", "invoice-agent"));

        // 2. Required mode: absent access_policy.toml + single SynapseAccessPolicy CRD with `rules: []`
        //    succeeds and enforces default-deny lockdown!
        let req_store = Arc::new(K8sResourceStore::new());
        req_store.upsert(
            CrdKind::AccessPolicy,
            "default".into(),
            "required-lockdown".into(),
            json!({ "rules": [] }),
        );
        let mut req_cfg = k8s_test_config(
            dir.path(),
            "http://127.0.0.1:8001",
            &ca_path,
            &tok_path,
            None,
        );
        req_cfg.access_policy_mode = crate::config::AccessPolicyMode::Required;

        let req_coord = ReloadCoordinator::bootstrap(
            req_cfg,
            test_ledger(),
            GatewayMetrics::noop(),
            Some(req_store.clone() as Arc<dyn OverlaySource>),
        )
        .await
        .unwrap();

        let req_snap = req_coord.gateway().snapshot();
        assert!(req_snap.access_policy().is_enforcing());
        assert!(!req_snap
            .access_policy()
            .allows_mcp_server(&caller, "acme", "erp"));
        assert!(!req_snap
            .access_policy()
            .allows_a2a_agent(&caller, "acme", "invoice-agent"));

        // Deleting the last CRD in Required mode when access_policy.toml is absent fails reload all-or-nothing,
        // keeping the enforcing lockdown active!
        assert!(req_store.remove(CrdKind::AccessPolicy, "default", "required-lockdown"));
        assert!(req_coord.reload(ReloadTrigger::K8s).await.is_err());
        assert!(req_coord
            .gateway()
            .snapshot()
            .access_policy()
            .is_enforcing());
    }

    #[tokio::test]
    async fn empty_synapse_quota_policy_crd_satisfies_required_mode_without_tripping_limits() {
        init_crypto();
        let dir = TempDir::new().unwrap();
        let ca_path = dir.path().join("ca.crt");
        let tok_path = dir.path().join("missing-token");
        let caller = crate::gateway::RequestCtx {
            tenant: Some("acme".into()),
            ..Default::default()
        };
        let check = crate::quotas::QuotaCheck {
            surface: crate::quotas::QuotaSurface::Model,
            default_tenant: "acme",
            ctx: &caller,
            target: crate::quotas::QuotaTarget::default(),
            estimated_input_tokens: 100,
        };

        // Required mode without quotas.toml succeeds when SynapseQuotaPolicy CRD with `rules: []` exists!
        let req_store = Arc::new(K8sResourceStore::new());
        req_store.upsert(
            CrdKind::QuotaPolicy,
            "default".into(),
            "empty-quotas".into(),
            json!({ "rules": [] }),
        );
        let mut req_cfg = k8s_test_config(
            dir.path(),
            "http://127.0.0.1:8001",
            &ca_path,
            &tok_path,
            None,
        );
        req_cfg.quotas_mode = crate::quotas::QuotasMode::Required;

        let req_coord = ReloadCoordinator::bootstrap(
            req_cfg,
            test_ledger(),
            GatewayMetrics::noop(),
            Some(req_store.clone() as Arc<dyn OverlaySource>),
        )
        .await
        .unwrap();

        let snap = req_coord.gateway().snapshot();
        assert!(snap.quota_policy().is_enforcing());
        assert_eq!(snap.quota_rules_count(), 0);
        // Zero quota rules trips no limits.
        assert!(req_coord
            .gateway()
            .quota_tracker()
            .acquire(snap.quota_policy(), &check)
            .is_ok());

        // Removing the last CRD in Required mode when quotas.toml is absent fails candidate reload!
        assert!(req_store.remove(CrdKind::QuotaPolicy, "default", "empty-quotas"));
        assert!(req_coord.reload(ReloadTrigger::K8s).await.is_err());
        assert!(req_coord.gateway().quota_policy().is_enforcing());

        // In Optional mode, removing the last CRD relaxes back to non-enforcing (`is_enforcing() == false`).
        let opt_store = Arc::new(K8sResourceStore::new());
        opt_store.upsert(
            CrdKind::QuotaPolicy,
            "default".into(),
            "empty-quotas".into(),
            json!({}),
        );
        let mut opt_cfg = k8s_test_config(
            dir.path(),
            "http://127.0.0.1:8001",
            &ca_path,
            &tok_path,
            None,
        );
        opt_cfg.quotas_mode = crate::quotas::QuotasMode::Optional;
        let opt_coord = ReloadCoordinator::bootstrap(
            opt_cfg,
            test_ledger(),
            GatewayMetrics::noop(),
            Some(opt_store.clone() as Arc<dyn OverlaySource>),
        )
        .await
        .unwrap();
        assert!(opt_coord.gateway().quota_policy().is_enforcing());
        assert!(opt_store.remove(CrdKind::QuotaPolicy, "default", "empty-quotas"));
        opt_coord.reload(ReloadTrigger::K8s).await.unwrap();
        assert!(!opt_coord.gateway().quota_policy().is_enforcing());
    }

    #[test]
    fn synapse_route_static_chat_rejects_jev_router() {
        for bad_spec in [
            json!({
                "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }],
                "jevRouter": { "defaultTier": "easy" }
            }),
            json!({
                "strategy": "static",
                "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }],
                "jev_router": { "default_tier": "easy" }
            }),
        ] {
            let store = K8sResourceStore::new();
            store.upsert(
                CrdKind::Route,
                "default".into(),
                "bad-static".into(),
                bad_spec,
            );
            let err = format!("{:#}", store.build_overlay(&HashMap::new()).unwrap_err());
            assert!(
                err.contains("jev_router requires strategy = \"jev\""),
                "expected jev_router strategy error, got: {err}"
            );
        }
    }

    #[tokio::test]
    async fn metadata_subdomain_namespace_and_identifier_validation_plus_sensitive_bearer_header() {
        init_crypto();
        // 1. DNS-1123 subdomain validation
        let max_sub = format!(
            "{}.{}.{}.{}",
            "a".repeat(63),
            "b".repeat(63),
            "c".repeat(63),
            "d".repeat(61)
        );
        assert_eq!(max_sub.len(), 253);
        for valid_sub in ["fast", "my-route.v1.prod", "0-a.9-z", max_sub.as_str()] {
            assert_eq!(validate_dns1123_subdomain(valid_sub).unwrap(), valid_sub);
        }
        let too_long_sub = format!("{max_sub}x");
        assert_eq!(too_long_sub.len(), 254);
        for bad_sub in [
            "",
            ".",
            "..",
            ".leading",
            "trailing.",
            "double..dot",
            "../evil",
            "a/b",
            "Upper.case",
            "bad\x1bname",
            "bad\nname",
            &"a".repeat(64),
            too_long_sub.as_str(),
        ] {
            assert!(
                validate_dns1123_subdomain(bad_sub).is_err(),
                "expected invalid DNS-1123 subdomain {bad_sub:?}"
            );
        }

        // 2. Direct K8sResourceStore::upsert with invalid (ns, meta_name) or control chars / >256 bytes in spec.alias / spec.policy
        for (bad_ns, bad_name) in [
            ("../kube-system", "ok-route"),
            ("bad\x1bns", "ok-route"),
            ("default", "../evil"),
            ("default", "bad/name"),
            ("default", "bad\x07name"),
            ("default", too_long_sub.as_str()),
        ] {
            let s = K8sResourceStore::new();
            s.upsert(
                CrdKind::Route,
                bad_ns.into(),
                bad_name.into(),
                json!({ "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }] }),
            );
            assert!(
                s.build_overlay(&HashMap::new()).is_err(),
                "expected build_overlay to reject ({bad_ns:?}, {bad_name:?})"
            );
        }

        let long_id = "x".repeat(257);
        for bad_route_spec in [
            json!({
                "alias": "bad\nalias",
                "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }]
            }),
            json!({
                "alias": "bad\x1balias",
                "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }]
            }),
            json!({
                "alias": long_id,
                "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }]
            }),
            json!({
                "policy": "bad\x00policy",
                "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }]
            }),
            json!({
                "policy": long_id,
                "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }]
            }),
        ] {
            let s = K8sResourceStore::new();
            s.upsert(
                CrdKind::Route,
                "default".into(),
                "r1".into(),
                bad_route_spec.clone(),
            );
            assert!(
                s.build_overlay(&HashMap::new()).is_err(),
                "expected build_overlay to reject route spec {bad_route_spec:?}"
            );
        }

        for bad_guard_spec in [
            json!({ "policy": "bad\tpolicy", "scanners": ["secrets"] }),
            json!({ "policy": "bad\x1bpolicy", "scanners": ["secrets"] }),
            json!({ "policy": long_id, "scanners": ["secrets"] }),
        ] {
            let s = K8sResourceStore::new();
            s.upsert(
                CrdKind::GuardrailPolicy,
                "default".into(),
                "g1".into(),
                bad_guard_spec.clone(),
            );
            assert!(
                s.build_overlay(&HashMap::new()).is_err(),
                "expected build_overlay to reject guardrail spec {bad_guard_spec:?}"
            );
        }

        // 3. Wire ingestion (list_kind + process_watch_line) skips objects with invalid metadata or mismatched namespace under WatchScope::Namespaced,
        //    and resolve_auth_header marks the Authorization HeaderValue sensitive!
        let dir = TempDir::new().unwrap();
        let ca_path = dir.path().join("ca.crt");
        let tok_path = dir.path().join("token");
        std::fs::write(&tok_path, "valid-bearer-jwt-token\n").unwrap();

        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(
                "/apis/synapse.sustentabilitas.io/v1alpha1/namespaces/team-a/synapseroutes",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "metadata": { "resourceVersion": "5" },
                "items": [
                    {
                        "metadata": { "name": "good.route-1", "namespace": "team-a" },
                        "spec": { "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }] }
                    },
                    {
                        "metadata": { "name": "wrong-ns-route", "namespace": "team-b" },
                        "spec": { "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }] }
                    },
                    {
                        "metadata": { "name": "../bad-name", "namespace": "team-a" },
                        "spec": { "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }] }
                    },
                    {
                        "metadata": { "name": "ctrl\u{001b}name", "namespace": "team-a" },
                        "spec": { "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }] }
                    }
                ]
            })))
            .mount(&mock)
            .await;
        for plural in [
            "synapseguardrailpolicies",
            "synapseaccesspolicies",
            "synapsemcpservers",
            "synapsea2aagents",
            "synapsequotapolicies",
        ] {
            Mock::given(method("GET"))
                .and(path(format!(
                    "/apis/synapse.sustentabilitas.io/v1alpha1/namespaces/team-a/{plural}"
                )))
                .respond_with(ResponseTemplate::new(404))
                .mount(&mock)
                .await;
        }

        let cfg = k8s_test_config(dir.path(), &mock.uri(), &ca_path, &tok_path, Some("team-a"));
        let client = K8sClient::from_config(&cfg).unwrap();
        let auth_hdr = client.resolve_auth_header().await.unwrap().unwrap();
        assert!(
            auth_hdr.is_sensitive(),
            "Bearer HeaderValue must be marked sensitive"
        );

        let store = Arc::new(K8sResourceStore::new());
        let ctrl = K8sController::new(client, Arc::clone(&store));
        ctrl.sync_all().await.unwrap();
        assert_eq!(store.len_of(CrdKind::Route), 1);

        let (reload_tx, mut reload_rx) = mpsc::channel(1);
        let mut saw_valid = false;
        // Watch event from wrong namespace is ignored under WatchScope::Namespaced("team-a")
        let wrong_ns_line = serde_json::to_vec(&json!({
            "type": "ADDED",
            "object": {
                "metadata": { "name": "spoofed", "namespace": "kube-system", "resourceVersion": "6" },
                "spec": { "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }] }
            }
        }))
        .unwrap();
        assert!(ctrl
            .process_watch_line(CrdKind::Route, &wrong_ns_line, &reload_tx, &mut saw_valid)
            .is_none());
        assert!(!saw_valid);
        assert!(reload_rx.try_recv().is_err());
        assert_eq!(store.len_of(CrdKind::Route), 1);

        // DELETED event from wrong namespace cannot delete team-a's route!
        let wrong_del_line = serde_json::to_vec(&json!({
            "type": "DELETED",
            "object": {
                "metadata": { "name": "good.route-1", "namespace": "team-b", "resourceVersion": "7" }
            }
        }))
        .unwrap();
        assert!(ctrl
            .process_watch_line(CrdKind::Route, &wrong_del_line, &reload_tx, &mut saw_valid)
            .is_none());
        assert_eq!(store.len_of(CrdKind::Route), 1);

        // Verify synapse-crds.yaml sets minimum: 1 (never minimum: 0) on outputHoldbackChars
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(Path::parent)
            .expect("workspace root");
        let crds_raw =
            std::fs::read_to_string(repo_root.join("deploy/kubernetes/crds/synapse-crds.yaml"))
                .unwrap();
        assert!(crds_raw.contains(
            "outputHoldbackChars:\n                  type: integer\n                  minimum: 1"
        ));
        assert!(crds_raw.contains(
            "output_holdback_chars:\n                  type: integer\n                  minimum: 1"
        ));
    }
}
