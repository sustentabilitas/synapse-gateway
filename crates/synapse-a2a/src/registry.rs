//! In-memory, TTL-scoped registry of A2A agents.
//!
//! Mirrors the `McpRegistry` pattern in `synapse-mcp`: a sync `RwLock`
//! guards a plain map, expiry is tracked via `Instant`, and a
//! `resolve_at` / `list_at` seam makes TTL expiry deterministically
//! testable. No lock is ever held across an `.await` — all operations
//! here are synchronous by construction.

use std::collections::{HashMap, HashSet};
use std::sync::{PoisonError, RwLock};
use std::time::{Duration, Instant};

use serde::{Deserialize, Deserializer};
use serde_json::Value;

/// Returns `true` when `id` is a safe, non-empty A2A agent identifier
/// (`1..=128` ASCII `[A-Za-z0-9._-]` bytes, excluding `.` and `..`).
pub fn is_valid_agent_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id != "."
        && id != ".."
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Normalize an optional guardrail policy name: trims surrounding whitespace
/// and collapses empty/whitespace-only strings to `None`.
pub(crate) fn normalize_policy(policy: Option<String>) -> Option<String> {
    policy.and_then(|raw| {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_owned())
        }
    })
}

pub(crate) fn deserialize_policy<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer).map(normalize_policy)
}

/// Origin of an A2A agent registration in [`A2aRegistry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistrationSource {
    Runtime,
    Declarative,
}

/// A single registered A2A agent, including its agent-card JSON.
#[derive(Debug, Clone)]
pub struct RegisteredA2aAgent {
    pub id: String,
    pub name: String,
    pub description: String,
    pub endpoint_url: String,
    pub card_url: String,
    pub tags: Vec<String>,
    pub card: Value,
    pub policy: Option<String>,
    /// Task 14, spec §5.5: every `message/send` (or stream-opening call) to
    /// this agent must be parked for human approval, independent of any
    /// guardrail content match — the CRD's `SynapseA2aAgent.spec.requiresApproval`.
    pub requires_approval: bool,
    pub source: RegistrationSource,
    expires_at: Option<Instant>,
}

/// Fields required to insert an agent into [`A2aRegistry`].
#[derive(Debug, Clone)]
pub struct A2aRegistration {
    pub id: String,
    pub name: String,
    pub description: String,
    pub endpoint_url: String,
    pub card_url: String,
    pub tags: Vec<String>,
    pub card: Value,
    pub ttl: Option<Duration>,
    pub policy: Option<String>,
    /// See [`RegisteredA2aAgent::requires_approval`].
    pub requires_approval: bool,
}

/// Registry of A2A agents, keyed by id. Registration is insert-only:
/// the first writer wins; duplicate ids are ignored.
pub struct A2aRegistry {
    inner: RwLock<HashMap<String, RegisteredA2aAgent>>,
}

impl A2aRegistry {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(HashMap::new()),
        }
    }

    /// Insert-only registration. Returns `true` if inserted, `false` if `id`
    /// is invalid or already present (existing entry is left unchanged).
    pub fn try_register(&self, reg: A2aRegistration) -> bool {
        self.try_register_with_source(reg, RegistrationSource::Runtime)
    }

    pub(crate) fn try_register_with_source(
        &self,
        reg: A2aRegistration,
        source: RegistrationSource,
    ) -> bool {
        if !is_valid_agent_id(&reg.id) {
            return false;
        }
        let mut guard = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        if guard.contains_key(&reg.id) {
            return false;
        }
        let id = reg.id.clone();
        guard.insert(
            id,
            RegisteredA2aAgent {
                id: reg.id,
                name: reg.name,
                description: reg.description,
                endpoint_url: reg.endpoint_url,
                card_url: reg.card_url,
                tags: reg.tags,
                card: reg.card,
                policy: normalize_policy(reg.policy),
                requires_approval: reg.requires_approval,
                source,
                expires_at: expiry_from_ttl(reg.ttl),
            },
        );
        true
    }

    /// Reconcile declarative A2A registrations atomically under a single write lock:
    /// - Filters `desired` to valid agent IDs (`is_valid_agent_id`).
    /// - Removes any existing `Declarative` entry whose ID is absent from `desired`.
    /// - Inserts or replaces every entry in `desired` with `RegistrationSource::Declarative`.
    /// - Leaves all other `RegistrationSource::Runtime` entries untouched.
    pub fn reconcile_declarative(&self, desired: Vec<A2aRegistration>) {
        let valid: Vec<A2aRegistration> = desired
            .into_iter()
            .filter(|reg| is_valid_agent_id(&reg.id))
            .collect();
        let desired_ids: HashSet<&str> = valid.iter().map(|r| r.id.as_str()).collect();
        let mut guard = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        guard.retain(|id, existing| {
            existing.source != RegistrationSource::Declarative || desired_ids.contains(id.as_str())
        });
        for reg in valid {
            let id = reg.id.clone();
            guard.insert(
                id,
                RegisteredA2aAgent {
                    id: reg.id,
                    name: reg.name,
                    description: reg.description,
                    endpoint_url: reg.endpoint_url,
                    card_url: reg.card_url,
                    tags: reg.tags,
                    card: reg.card,
                    policy: normalize_policy(reg.policy),
                    requires_approval: reg.requires_approval,
                    source: RegistrationSource::Declarative,
                    expires_at: expiry_from_ttl(reg.ttl),
                },
            );
        }
    }

    /// Remove an agent by id. No-op if absent.
    pub fn deregister(&self, id: &str) {
        self.inner
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(id);
    }

    /// Resolve an agent by id if present and unexpired. An expired entry
    /// is lazily dropped from the registry.
    pub fn resolve(&self, id: &str) -> Option<RegisteredA2aAgent> {
        self.resolve_at(id, Instant::now())
    }

    /// Test seam: resolve as of `now` instead of `Instant::now()`.
    pub fn resolve_at(&self, id: &str, now: Instant) -> Option<RegisteredA2aAgent> {
        let mut guard = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        match guard.get(id) {
            Some(entry) if is_expired(entry, now) => {
                guard.remove(id);
                None
            }
            Some(entry) => Some(entry.clone()),
            None => None,
        }
    }

    /// List all unexpired agents. Expired entries are lazily dropped.
    pub fn list(&self) -> Vec<RegisteredA2aAgent> {
        self.list_at(Instant::now())
    }

    /// Test seam: list as of `now` instead of `Instant::now()`.
    pub fn list_at(&self, now: Instant) -> Vec<RegisteredA2aAgent> {
        let mut guard = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        guard.retain(|_, agent| !is_expired(agent, now));
        guard.values().cloned().collect()
    }
}

impl Default for A2aRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Convert an optional TTL into an absolute `expires_at` instant.
fn expiry_from_ttl(ttl: Option<Duration>) -> Option<Instant> {
    ttl.and_then(|d| Instant::now().checked_add(d))
}

fn is_expired(agent: &RegisteredA2aAgent, now: Instant) -> bool {
    agent.expires_at.map(|e| now >= e).unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn register_sample(r: &A2aRegistry, id: &str, endpoint_url: &str, ttl: Option<Duration>) {
        assert!(r.try_register(A2aRegistration {
            id: id.into(),
            name: id.into(),
            description: "d".into(),
            endpoint_url: endpoint_url.into(),
            card_url: format!("http://gateway/{id}"),
            tags: vec![],
            card: serde_json::json!({}),
            ttl,
            policy: None,
            requires_approval: false,
        }));
    }

    #[test]
    fn register_resolve_and_list() {
        let r = A2aRegistry::new();
        let card = serde_json::json!({"name":"GHG","description":"d","url":"http://p/a2a/agents/ghg","version":"1.0","skills":[]});
        assert!(r.try_register(A2aRegistration {
            id: "ghg-emissions".into(),
            name: "GHG Emissions".into(),
            description: "d".into(),
            endpoint_url: "http://ploutonion/a2a/agents/ghg-emissions".into(),
            card_url: "http://gateway/a2a/agents/ghg-emissions/.well-known/agent-card.json".into(),
            tags: vec!["ghg".into()],
            card,
            ttl: None,
            policy: Some("strict-pii".into()),
            requires_approval: false,
        }));
        let resolved = r.resolve("ghg-emissions");
        assert_eq!(
            resolved.as_ref().map(|a| a.endpoint_url.clone()),
            Some("http://ploutonion/a2a/agents/ghg-emissions".into())
        );
        assert_eq!(resolved.and_then(|a| a.policy), Some("strict-pii".into()));
        assert_eq!(r.list().len(), 1);
    }

    #[test]
    fn resolve_unknown_id_returns_none() {
        let r = A2aRegistry::new();
        assert!(r.resolve("missing").is_none());
    }

    #[test]
    fn try_register_same_id_is_ignored() {
        let r = A2aRegistry::new();
        assert!(r.try_register(A2aRegistration {
            id: "ghg".into(),
            name: "ghg".into(),
            description: "d".into(),
            endpoint_url: "http://old/a2a".into(),
            card_url: "http://gateway/ghg".into(),
            tags: vec![],
            card: serde_json::json!({"v": 1}),
            ttl: None,
            policy: None,
            requires_approval: false,
        }));
        assert!(!r.try_register(A2aRegistration {
            id: "ghg".into(),
            name: "ghg".into(),
            description: "d".into(),
            endpoint_url: "http://new/a2a".into(),
            card_url: "http://gateway/ghg".into(),
            tags: vec![],
            card: serde_json::json!({"v": 2}),
            ttl: None,
            policy: Some("other".into()),
            requires_approval: false,
        }));
        let agent = r.resolve("ghg").unwrap();
        assert_eq!(agent.endpoint_url, "http://old/a2a");
        assert_eq!(agent.card["v"], 1);
        assert_eq!(r.list().len(), 1);
    }

    #[test]
    fn deregister_then_resolve_returns_none() {
        let r = A2aRegistry::new();
        register_sample(&r, "ghg", "http://p/a2a", None);
        r.deregister("ghg");
        assert!(r.resolve("ghg").is_none());
    }

    #[test]
    fn ttl_expiry_via_resolve_at() {
        let r = A2aRegistry::new();
        let now = Instant::now();
        register_sample(
            &r,
            "alpha",
            "http://alpha.local/a2a",
            Some(Duration::from_secs(10)),
        );

        // Before expiry: resolves.
        assert_eq!(
            r.resolve_at("alpha", now + Duration::from_secs(5))
                .map(|a| a.endpoint_url),
            Some("http://alpha.local/a2a".into())
        );

        // After expiry: None, and the entry is dropped from the map.
        assert!(r
            .resolve_at("alpha", now + Duration::from_secs(20))
            .is_none());
        assert!(!r.inner.read().unwrap().contains_key("alpha"));
    }

    #[test]
    fn ttl_expiry_via_list_at() {
        let r = A2aRegistry::new();
        let now = Instant::now();
        register_sample(
            &r,
            "alpha",
            "http://alpha.local/a2a",
            Some(Duration::from_secs(10)),
        );

        assert_eq!(r.list_at(now + Duration::from_secs(5)).len(), 1);
        assert_eq!(r.list_at(now + Duration::from_secs(20)).len(), 0);
        assert!(!r.inner.read().unwrap().contains_key("alpha"));
    }

    #[test]
    fn try_register_rejects_unsafe_agent_ids() {
        let r = A2aRegistry::new();
        for bad_id in [
            "",
            ".",
            "..",
            "../v1/chat/completions",
            "ghg?x=1",
            "ghg#frag",
            "ghg agent",
            "ghg/sub",
            &"a".repeat(129),
        ] {
            assert!(!is_valid_agent_id(bad_id), "expected invalid id {bad_id:?}");
            assert!(!r.try_register(A2aRegistration {
                id: bad_id.into(),
                name: "bad".into(),
                description: "d".into(),
                endpoint_url: "http://p/a2a".into(),
                card_url: "http://p/card.json".into(),
                tags: vec![],
                card: serde_json::json!({}),
                ttl: None,
                policy: None,
                requires_approval: false,
            }));
        }
        assert!(r.list().is_empty());

        for good_id in ["ghg-emissions", "agent_v1.2", &"a".repeat(128)] {
            assert!(is_valid_agent_id(good_id), "expected valid id {good_id:?}");
        }
    }

    #[test]
    fn reconcile_declarative_preserves_runtime_replaces_declared_and_prunes_stale() {
        let r = A2aRegistry::new();
        register_sample(&r, "runtime-keep", "http://runtime/keep", None);
        register_sample(&r, "shared-id", "http://runtime/old", None);
        assert_eq!(
            r.resolve("runtime-keep").unwrap().source,
            RegistrationSource::Runtime
        );

        // First declarative reconcile: claims `shared-id`, adds `decl-a` and `decl-b`,
        // ignores invalid id `../bad`, and leaves `runtime-keep` untouched.
        r.reconcile_declarative(vec![
            A2aRegistration {
                id: "shared-id".into(),
                name: "Shared Declarative".into(),
                description: "d".into(),
                endpoint_url: "http://declarative/shared-v1".into(),
                card_url: "http://declarative/shared/card.json".into(),
                tags: vec!["v1".into()],
                card: serde_json::json!({"v": 1}),
                ttl: None,
                policy: Some("  strict-a2a  ".into()),
                requires_approval: false,
            },
            A2aRegistration {
                id: "decl-a".into(),
                name: "Decl A".into(),
                description: "d".into(),
                endpoint_url: "http://declarative/a-v1".into(),
                card_url: "http://declarative/a/card.json".into(),
                tags: vec![],
                card: serde_json::json!({}),
                ttl: None,
                policy: None,
                requires_approval: false,
            },
            A2aRegistration {
                id: "../bad".into(),
                name: "Bad".into(),
                description: "d".into(),
                endpoint_url: "http://declarative/bad".into(),
                card_url: "http://declarative/bad/card.json".into(),
                tags: vec![],
                card: serde_json::json!({}),
                ttl: None,
                policy: None,
                requires_approval: false,
            },
        ]);

        let runtime_keep = r.resolve("runtime-keep").unwrap();
        assert_eq!(runtime_keep.source, RegistrationSource::Runtime);
        assert_eq!(runtime_keep.endpoint_url, "http://runtime/keep");

        let shared = r.resolve("shared-id").unwrap();
        assert_eq!(shared.source, RegistrationSource::Declarative);
        assert_eq!(shared.endpoint_url, "http://declarative/shared-v1");
        assert_eq!(shared.policy.as_deref(), Some("strict-a2a"));

        assert_eq!(
            r.resolve("decl-a").unwrap().source,
            RegistrationSource::Declarative
        );
        assert!(r.resolve("../bad").is_none());

        // Second declarative reconcile: updates `decl-a`, drops `shared-id` (was Declarative),
        // and still preserves `runtime-keep`!
        r.reconcile_declarative(vec![A2aRegistration {
            id: "decl-a".into(),
            name: "Decl A v2".into(),
            description: "d".into(),
            endpoint_url: "http://declarative/a-v2".into(),
            card_url: "http://declarative/a/card.json".into(),
            tags: vec![],
            card: serde_json::json!({"v": 2}),
            ttl: None,
            policy: None,
            requires_approval: false,
        }]);

        assert!(r.resolve("shared-id").is_none());
        let decl_a = r.resolve("decl-a").unwrap();
        assert_eq!(decl_a.endpoint_url, "http://declarative/a-v2");
        assert_eq!(decl_a.source, RegistrationSource::Declarative);
        assert_eq!(
            r.resolve("runtime-keep").unwrap().endpoint_url,
            "http://runtime/keep"
        );
    }
}
