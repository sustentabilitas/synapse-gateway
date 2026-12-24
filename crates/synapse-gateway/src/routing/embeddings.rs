//! Embedding route table: alias → declared output dimension + ordered fallback legs.
use crate::routing::table::ChainLeg;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct EmbeddingEntry {
    pub dimensions: u32,
    pub legs: Vec<ChainLeg>,
    #[serde(default)]
    pub policy: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct EmbeddingsFile {
    #[serde(default)]
    embeddings: HashMap<String, EmbeddingEntry>,
}

#[derive(Debug, Clone, Default)]
pub struct EmbeddingRouteTable {
    routes: HashMap<String, EmbeddingEntry>,
}

impl EmbeddingRouteTable {
    pub fn from_toml_str(s: &str) -> anyhow::Result<Self> {
        let routes = toml::from_str::<EmbeddingsFile>(s)?.embeddings;
        for (alias, e) in &routes {
            anyhow::ensure!(
                e.dimensions > 0,
                "embedding alias '{alias}' has dimensions = 0"
            );
            anyhow::ensure!(!e.legs.is_empty(), "embedding alias '{alias}' has no legs");
        }
        Ok(Self { routes })
    }

    pub fn legs(&self, alias: &str) -> Option<&[ChainLeg]> {
        self.routes.get(alias).map(|e| e.legs.as_slice())
    }

    pub fn dimensions(&self, alias: &str) -> Option<u32> {
        self.routes.get(alias).map(|e| e.dimensions)
    }

    /// Guardrails policy named by an embedding alias, or `None` when unset.
    pub fn policy_of(&self, alias: &str) -> Option<&str> {
        self.routes.get(alias).and_then(|e| e.policy.as_deref())
    }

    /// Every `(alias, policy)` pair an embedding alias names, sorted by alias.
    pub fn route_policies(&self) -> Vec<(&str, &str)> {
        let mut v: Vec<(&str, &str)> = self
            .routes
            .iter()
            .filter_map(|(a, e)| e.policy.as_deref().map(|p| (a.as_str(), p)))
            .collect();
        v.sort();
        v
    }

    /// Every `(alias, policy)` pair this table actually screens under at
    /// request time — unlike `route_policies`, this includes every alias
    /// with *no* explicit `policy` field too, resolved to `"default"`,
    /// matching `Gateway::guard_lane`'s own `policy.unwrap_or("default")`
    /// (the single chokepoint every guard lane, embeddings included,
    /// funnels through). See `RouteTable::effective_policies`'s own docs
    /// for why a caller validating reachability needs this, not
    /// `route_policies`.
    pub fn effective_policies(&self) -> Vec<(&str, &str)> {
        let mut v: Vec<(&str, &str)> = self
            .routes
            .iter()
            .map(|(a, e)| (a.as_str(), e.policy.as_deref().unwrap_or("default")))
            .collect();
        v.sort();
        v
    }

    pub fn aliases(&self) -> Vec<String> {
        let mut v: Vec<String> = self.routes.keys().cloned().collect();
        v.sort();
        v
    }

    pub fn len(&self) -> usize {
        self.routes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.routes.is_empty()
    }

    /// Merge `overlays` on top of `self`, validating dimensions and legs.
    pub fn with_overlays(
        &self,
        overlays: BTreeMap<String, EmbeddingEntry>,
    ) -> anyhow::Result<Self> {
        let mut routes = self.routes.clone();
        for (alias, entry) in overlays {
            anyhow::ensure!(
                entry.dimensions > 0,
                "embedding alias '{alias}' has dimensions = 0"
            );
            anyhow::ensure!(
                !entry.legs.is_empty(),
                "embedding alias '{alias}' has no legs"
            );
            routes.insert(alias, entry);
        }
        Ok(Self { routes })
    }

    /// This table with every leg belonging to `drop` removed, and any alias left
    /// with no legs removed entirely. Mirrors `RouteTable::without_providers`.
    pub fn without_providers(&self, drop: &HashSet<String>) -> Self {
        let routes: HashMap<String, EmbeddingEntry> = self
            .routes
            .iter()
            .map(|(alias, entry)| {
                let legs: Vec<ChainLeg> = entry
                    .legs
                    .iter()
                    .filter(|l| !drop.contains(&l.provider))
                    .cloned()
                    .collect();
                (
                    alias.clone(),
                    EmbeddingEntry {
                        dimensions: entry.dimensions,
                        legs,
                        policy: entry.policy.clone(),
                    },
                )
            })
            .filter(|(_, entry)| !entry.legs.is_empty())
            .collect();
        Self { routes }
    }

    pub fn referenced_providers(&self) -> HashSet<String> {
        self.routes
            .values()
            .flat_map(|e| &e.legs)
            .map(|l| l.provider.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn without_providers_drops_legs_then_empty_aliases() {
        let table = EmbeddingRouteTable::from_toml_str(
            r#"
            [embeddings."multi"]
            dimensions = 768
            legs = [
              { provider = "vertex", model = "text-embedding-004" },
              { provider = "openai", model = "text-embedding-3-small" },
            ]
            [embeddings."vertex-only"]
            dimensions = 768
            legs = [{ provider = "vertex", model = "text-embedding-004" }]
        "#,
        )
        .unwrap()
        .without_providers(&["vertex".to_string()].into_iter().collect());

        // multi survives on openai, keeping its declared dimensions.
        assert_eq!(table.legs("multi").unwrap().len(), 1);
        assert_eq!(table.legs("multi").unwrap()[0].provider, "openai");
        assert_eq!(table.dimensions("multi"), Some(768));
        // vertex-only has nothing left to serve it.
        assert!(table.legs("vertex-only").is_none());
        assert_eq!(table.aliases(), vec!["multi".to_string()]);
    }

    use super::*;

    const SAMPLE: &str = r#"
        [embeddings."default-embed"]
        dimensions = 768
        legs = [
          { provider = "vertex", model = "text-embedding-004" },
          { provider = "openai", model = "text-embedding-3-small" },
        ]
    "#;

    #[test]
    fn effective_policies_resolves_unset_policy_to_default() {
        let t = EmbeddingRouteTable::from_toml_str(
            r#"
            [embeddings."a"]
            dimensions = 4
            policy = "strict"
            legs = [{ provider = "vertex", model = "x" }]
            [embeddings."b"]
            dimensions = 4
            legs = [{ provider = "vertex", model = "x" }]
        "#,
        )
        .unwrap();
        assert_eq!(t.route_policies(), vec![("a", "strict")]);
        // "b" names no policy and resolves to "default" — the same thing
        // `Gateway::guard_lane`'s own `policy.unwrap_or("default")` does
        // for it at request time.
        assert_eq!(
            t.effective_policies(),
            vec![("a", "strict"), ("b", "default")]
        );
    }

    #[test]
    fn parses_dimensions_and_legs() {
        let t = EmbeddingRouteTable::from_toml_str(SAMPLE).unwrap();
        assert_eq!(t.dimensions("default-embed"), Some(768));
        let legs = t.legs("default-embed").unwrap();
        assert_eq!(legs.len(), 2);
        assert_eq!(
            legs[0],
            ChainLeg {
                provider: "vertex".into(),
                model: "text-embedding-004".into(),
                ..Default::default()
            }
        );
        assert!(t.legs("nope").is_none());
        assert!(t.referenced_providers().contains("openai"));
    }

    #[test]
    fn missing_dimensions_is_rejected() {
        let bad = r#"
            [embeddings."x"]
            legs = [{ provider = "vertex", model = "text-embedding-004" }]
        "#;
        assert!(EmbeddingRouteTable::from_toml_str(bad).is_err());
    }

    #[test]
    fn empty_legs_is_rejected() {
        let bad = r#"
            [embeddings."x"]
            dimensions = 768
            legs = []
        "#;
        assert!(EmbeddingRouteTable::from_toml_str(bad).is_err());
    }
    #[test]
    fn embedding_policy_is_parsed_and_survives_provider_pruning() {
        let table = EmbeddingRouteTable::from_toml_str(
            r#"
            [embeddings."guarded"]
            dimensions = 768
            policy = "secrets_only"
            legs = [
              { provider = "vertex", model = "text-embedding-004" },
              { provider = "openai", model = "text-embedding-3-small" },
            ]
            [embeddings."plain"]
            dimensions = 768
            legs = [{ provider = "vertex", model = "text-embedding-004" }]
        "#,
        )
        .unwrap();
        assert_eq!(table.policy_of("guarded"), Some("secrets_only"));
        assert_eq!(table.policy_of("plain"), None);
        assert_eq!(table.route_policies(), vec![("guarded", "secrets_only")]);
        let pruned = table.without_providers(&HashSet::from(["openai".to_string()]));
        assert_eq!(pruned.policy_of("guarded"), Some("secrets_only"));
    }

    #[test]
    fn with_overlays_merges_and_validates_entries() {
        let base = EmbeddingRouteTable::from_toml_str(SAMPLE).unwrap();
        let merged = base
            .with_overlays(BTreeMap::from([(
                "crd-embed".into(),
                EmbeddingEntry {
                    dimensions: 1536,
                    legs: vec![ChainLeg {
                        provider: "openai".into(),
                        model: "text-embedding-3-large".into(),
                        ..Default::default()
                    }],
                    policy: Some("strict".into()),
                },
            )]))
            .unwrap();
        assert_eq!(merged.len(), 2);
        assert_eq!(merged.dimensions("crd-embed"), Some(1536));
        assert_eq!(merged.policy_of("crd-embed"), Some("strict"));

        assert!(base
            .with_overlays(BTreeMap::from([(
                "bad".into(),
                EmbeddingEntry {
                    dimensions: 0,
                    legs: vec![ChainLeg {
                        provider: "openai".into(),
                        model: "m".into(),
                        ..Default::default()
                    }],
                    policy: None,
                },
            )]))
            .is_err());
    }
}
