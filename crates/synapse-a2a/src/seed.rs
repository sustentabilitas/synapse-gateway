//! Boot-time seed of `A2aRegistry` from TOML + HTTP card fetch.

use std::collections::HashSet;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use backon::{ExponentialBuilder, Retryable};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::{info, warn};

use crate::registry::{
    is_valid_agent_id, normalize_policy, A2aRegistration, A2aRegistry, RegistrationSource,
};

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct A2aSeedFile {
    #[serde(default)]
    pub a2a_agents: Vec<A2aSeedAgent>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct A2aSeedAgent {
    pub id: String,
    pub name: String,
    pub description: String,
    pub endpoint_url: String,
    pub card_url: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub ttl_seconds: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::registry::deserialize_policy"
    )]
    pub policy: Option<String>,
    /// See [`crate::registry::RegisteredA2aAgent::requires_approval`].
    #[serde(default)]
    pub requires_approval: bool,
}

pub fn parse_seed_toml(raw: &str) -> Result<A2aSeedFile> {
    let file: A2aSeedFile = toml::from_str(raw).context("parsing a2a seed TOML")?;
    for agent in &file.a2a_agents {
        if !is_valid_agent_id(&agent.id) {
            anyhow::bail!("invalid a2a seed agent id {:?}", agent.id);
        }
    }
    Ok(file)
}

fn retryable_status(status: StatusCode) -> bool {
    status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS
}

#[derive(Debug)]
enum CardFetchError {
    Retryable(anyhow::Error),
    Fatal(anyhow::Error),
}

impl std::fmt::Display for CardFetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Retryable(e) | Self::Fatal(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for CardFetchError {}

async fn fetch_card(client: &reqwest::Client, card_url: &str) -> Result<Value> {
    let op = || async {
        let resp = client
            .get(card_url)
            .send()
            .await
            .map_err(|e| CardFetchError::Retryable(e.into()))?;
        let status = resp.status();
        if retryable_status(status) {
            return Err(CardFetchError::Retryable(anyhow::anyhow!(
                "HTTP {status} from {card_url}"
            )));
        }
        if !status.is_success() {
            return Err(CardFetchError::Fatal(anyhow::anyhow!(
                "HTTP {status} from {card_url}"
            )));
        }
        let card: Value = resp
            .json()
            .await
            .map_err(|e| CardFetchError::Fatal(e.into()))?;
        Ok(card)
    };

    // 3 attempts total: 1 initial + 2 retries (mirrors synapse-gateway's
    // `resilience.rs`, where `with_max_times` counts retries-after-first).
    let builder = ExponentialBuilder::default()
        .with_min_delay(Duration::from_millis(200))
        .with_max_delay(Duration::from_secs(5))
        .with_factor(2.0)
        .with_max_times(2)
        .with_jitter();

    op.retry(builder)
        .when(|e| matches!(e, CardFetchError::Retryable(_)))
        .notify(|e, dur| {
            warn!(error = %e, delay_ms = dur.as_millis(), card_url, "retrying a2a card fetch");
        })
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))
}

/// Validate agent IDs, reject duplicates, and fetch/parse every agent's card
/// all-or-nothing without mutating an [`A2aRegistry`].
pub async fn build_seed_registrations(
    agents: &[A2aSeedAgent],
    client: &reqwest::Client,
) -> Result<Vec<A2aRegistration>> {
    let mut seen_ids = HashSet::with_capacity(agents.len());
    let mut registrations = Vec::with_capacity(agents.len());

    for agent in agents {
        if !is_valid_agent_id(&agent.id) {
            anyhow::bail!("invalid a2a seed agent id {:?}", agent.id);
        }
        if !seen_ids.insert(agent.id.clone()) {
            anyhow::bail!("duplicate a2a seed agent id {:?}", agent.id);
        }
        let card = fetch_card(client, &agent.card_url).await.with_context(|| {
            format!(
                "fetching agent card for '{}' from {}",
                agent.id, agent.card_url
            )
        })?;
        registrations.push(A2aRegistration {
            id: agent.id.clone(),
            name: agent.name.clone(),
            description: agent.description.clone(),
            endpoint_url: agent.endpoint_url.clone(),
            card_url: agent.card_url.clone(),
            tags: agent.tags.clone(),
            card,
            ttl: agent.ttl_seconds.map(Duration::from_secs),
            policy: normalize_policy(agent.policy.clone()),
            requires_approval: agent.requires_approval,
        });
    }

    Ok(registrations)
}

/// Fetch cards and insert-only register each agent.
///
/// Unreachable or invalid cards are **skipped** after retries (warn + continue)
/// so boot does not deadlock when a peer agent (e.g. ploutonion) is still
/// starting. Bad TOML / I/O still fail in [`seed_from_path`].
pub async fn seed_agents(
    registry: &A2aRegistry,
    agents: &[A2aSeedAgent],
    client: &reqwest::Client,
) -> Result<()> {
    for agent in agents {
        if !is_valid_agent_id(&agent.id) {
            warn!(
                id = %agent.id,
                "skipping a2a seed agent: invalid agent id"
            );
            continue;
        }
        let card = match fetch_card(client, &agent.card_url).await {
            Ok(card) => card,
            Err(error) => {
                warn!(
                    id = %agent.id,
                    card_url = %agent.card_url,
                    error = %error,
                    "skipping a2a seed agent: card fetch failed after retries"
                );
                continue;
            }
        };
        let inserted = registry.try_register_with_source(
            A2aRegistration {
                id: agent.id.clone(),
                name: agent.name.clone(),
                description: agent.description.clone(),
                endpoint_url: agent.endpoint_url.clone(),
                card_url: agent.card_url.clone(),
                tags: agent.tags.clone(),
                card,
                ttl: agent.ttl_seconds.map(Duration::from_secs),
                policy: normalize_policy(agent.policy.clone()),
                requires_approval: agent.requires_approval,
            },
            RegistrationSource::Declarative,
        );
        if inserted {
            info!(id = %agent.id, "seeded a2a agent");
        } else {
            warn!(id = %agent.id, "skipping duplicate a2a seed id");
        }
    }
    Ok(())
}

/// Load TOML from `path` and seed. Caller must only invoke when the path exists.
pub async fn seed_from_path(registry: &A2aRegistry, path: impl AsRef<Path>) -> Result<()> {
    let path = path.as_ref();
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("reading a2a seed file {}", path.display()))?;
    let file = parse_seed_toml(&raw)?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .context("building reqwest client for a2a seed")?;
    seed_agents(registry, &file.a2a_agents, &client).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn sample_card() -> Value {
        serde_json::json!({
            "name": "GHG Emissions",
            "description": "d",
            "url": "http://ploutonion/a2a/agents/ghg-emissions",
            "version": "1.0",
            "skills": []
        })
    }

    #[test]
    fn parse_seed_toml_reads_agents() {
        let raw = r#"
[[a2a_agents]]
id = "ghg-emissions"
name = "GHG Emissions"
description = "Estimates GHG emissions"
endpoint_url = "http://ploutonion/a2a/agents/ghg-emissions"
card_url = "http://ploutonion/card.json"
tags = ["ghg"]
ttl_seconds = 3600
"#;
        let file = parse_seed_toml(raw).unwrap();
        assert_eq!(file.a2a_agents.len(), 1);
        assert_eq!(file.a2a_agents[0].id, "ghg-emissions");
        assert_eq!(file.a2a_agents[0].ttl_seconds, Some(3600));
        assert_eq!(file.a2a_agents[0].policy, None);
    }

    #[test]
    fn parse_seed_toml_trims_policy_and_normalizes_whitespace_to_none() {
        let raw = r#"
[[a2a_agents]]
id = "with-policy"
name = "With Policy"
description = "d"
endpoint_url = "http://ploutonion/a2a/agents/with-policy"
card_url = "http://ploutonion/card.json"
policy = "  strict-pii  "

[[a2a_agents]]
id = "blank-policy"
name = "Blank Policy"
description = "d"
endpoint_url = "http://ploutonion/a2a/agents/blank-policy"
card_url = "http://ploutonion/card.json"
policy = "   "
"#;
        let file = parse_seed_toml(raw).unwrap();
        assert_eq!(file.a2a_agents.len(), 2);
        assert_eq!(file.a2a_agents[0].policy.as_deref(), Some("strict-pii"));
        assert_eq!(file.a2a_agents[1].policy, None);
    }

    #[test]
    fn parse_empty_or_comment_only_yields_zero_agents() {
        assert!(parse_seed_toml("").unwrap().a2a_agents.is_empty());
        assert!(parse_seed_toml("# only comments\n")
            .unwrap()
            .a2a_agents
            .is_empty());
    }

    #[test]
    fn parse_invalid_toml_errors() {
        assert!(parse_seed_toml("[[a2a_agents]\n").is_err());
    }

    #[tokio::test]
    async fn seed_fetches_card_and_registers() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/card.json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(sample_card()))
            .mount(&server)
            .await;

        let registry = A2aRegistry::new();
        let agent = A2aSeedAgent {
            id: "ghg-emissions".into(),
            name: "GHG Emissions".into(),
            description: "d".into(),
            endpoint_url: "http://ploutonion/a2a/agents/ghg-emissions".into(),
            card_url: format!("{}/card.json", server.uri()),
            tags: vec!["ghg".into()],
            ttl_seconds: None,
            policy: None,
            requires_approval: false,
        };
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap();
        seed_agents(&registry, &[agent], &client).await.unwrap();
        let got = registry.resolve("ghg-emissions").unwrap();
        assert_eq!(got.card["name"], "GHG Emissions");
        assert_eq!(
            got.endpoint_url,
            "http://ploutonion/a2a/agents/ghg-emissions"
        );
    }

    #[tokio::test]
    async fn seed_retries_5xx_then_succeeds() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/card.json"))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/card.json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(sample_card()))
            .mount(&server)
            .await;

        let registry = A2aRegistry::new();
        let agent = A2aSeedAgent {
            id: "ghg-emissions".into(),
            name: "GHG".into(),
            description: "d".into(),
            endpoint_url: "http://p/a2a".into(),
            card_url: format!("{}/card.json", server.uri()),
            tags: vec![],
            ttl_seconds: None,
            policy: None,
            requires_approval: false,
        };
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap();
        seed_agents(&registry, &[agent], &client).await.unwrap();
        assert!(registry.resolve("ghg-emissions").is_some());
    }

    #[tokio::test]
    async fn seed_skips_agent_after_retry_exhaustion() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/card.json"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;

        let registry = A2aRegistry::new();
        let agent = A2aSeedAgent {
            id: "ghg-emissions".into(),
            name: "GHG".into(),
            description: "d".into(),
            endpoint_url: "http://p/a2a".into(),
            card_url: format!("{}/card.json", server.uri()),
            tags: vec![],
            ttl_seconds: None,
            policy: None,
            requires_approval: false,
        };
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap();
        seed_agents(&registry, &[agent], &client).await.unwrap();
        assert!(registry.resolve("ghg-emissions").is_none());
    }

    #[tokio::test]
    async fn seed_duplicate_id_skips_second() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/card.json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(sample_card()))
            .expect(2)
            .mount(&server)
            .await;

        let registry = A2aRegistry::new();
        let make = || A2aSeedAgent {
            id: "ghg-emissions".into(),
            name: "GHG".into(),
            description: "d".into(),
            endpoint_url: "http://first/a2a".into(),
            card_url: format!("{}/card.json", server.uri()),
            tags: vec![],
            ttl_seconds: None,
            policy: None,
            requires_approval: false,
        };
        let mut second = make();
        second.endpoint_url = "http://second/a2a".into();
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap();
        seed_agents(&registry, &[make(), second], &client)
            .await
            .unwrap();
        assert_eq!(
            registry.resolve("ghg-emissions").unwrap().endpoint_url,
            "http://first/a2a"
        );
    }

    #[tokio::test]
    async fn seed_skips_non_retryable_4xx_and_continues() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/missing.json"))
            .respond_with(ResponseTemplate::new(404))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/ok.json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(sample_card()))
            .expect(1)
            .mount(&server)
            .await;

        let registry = A2aRegistry::new();
        let missing = A2aSeedAgent {
            id: "missing".into(),
            name: "x".into(),
            description: "d".into(),
            endpoint_url: "http://p/a2a".into(),
            card_url: format!("{}/missing.json", server.uri()),
            tags: vec![],
            ttl_seconds: None,
            policy: None,
            requires_approval: false,
        };
        let ok = A2aSeedAgent {
            id: "ghg-emissions".into(),
            name: "GHG".into(),
            description: "d".into(),
            endpoint_url: "http://p/a2a".into(),
            card_url: format!("{}/ok.json", server.uri()),
            tags: vec![],
            ttl_seconds: None,
            policy: None,
            requires_approval: false,
        };
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap();
        seed_agents(&registry, &[missing, ok], &client)
            .await
            .unwrap();
        assert!(registry.resolve("missing").is_none());
        assert!(registry.resolve("ghg-emissions").is_some());
    }

    #[tokio::test]
    async fn parse_and_seed_reject_unsafe_agent_ids() {
        for bad_id in [
            "",
            ".",
            "..",
            "../v1/chat/completions",
            "ghg?x=1",
            "ghg#frag",
        ] {
            let raw = format!(
                r#"
[[a2a_agents]]
id = {bad_id:?}
name = "Bad"
description = "d"
endpoint_url = "http://ploutonion/a2a"
card_url = "http://ploutonion/card.json"
"#
            );
            assert!(
                parse_seed_toml(&raw).is_err(),
                "expected parse_seed_toml to reject id {bad_id:?}"
            );
        }

        // Direct Rust struct construction in seed_agents also skips invalid IDs without fetching.
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/card.json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(sample_card()))
            .expect(0)
            .mount(&server)
            .await;

        let registry = A2aRegistry::new();
        let bad = A2aSeedAgent {
            id: "../v1/chat/completions".into(),
            name: "Bad".into(),
            description: "d".into(),
            endpoint_url: "http://p/a2a".into(),
            card_url: format!("{}/card.json", server.uri()),
            tags: vec![],
            ttl_seconds: None,
            policy: None,
            requires_approval: false,
        };
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        seed_agents(&registry, &[bad], &client).await.unwrap();
        assert!(registry.list().is_empty());
    }

    #[tokio::test]
    async fn build_seed_registrations_validates_all_or_nothing_without_mutating_registry() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ok.json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(sample_card()))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/missing.json"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();

        let ok_agent = A2aSeedAgent {
            id: "ghg-emissions".into(),
            name: "GHG".into(),
            description: "d".into(),
            endpoint_url: "http://p/a2a".into(),
            card_url: format!("{}/ok.json", server.uri()),
            tags: vec!["ghg".into()],
            ttl_seconds: Some(60),
            policy: Some("  strict  ".into()),
            requires_approval: false,
        };
        let built = build_seed_registrations(std::slice::from_ref(&ok_agent), &client)
            .await
            .unwrap();
        assert_eq!(built.len(), 1);
        assert_eq!(built[0].id, "ghg-emissions");
        assert_eq!(built[0].policy.as_deref(), Some("strict"));

        // Duplicate ID fails all-or-nothing.
        let dup_err = build_seed_registrations(&[ok_agent.clone(), ok_agent.clone()], &client)
            .await
            .unwrap_err();
        assert!(dup_err.to_string().contains("duplicate"));

        // Failed card fetch fails all-or-nothing.
        let bad_card = A2aSeedAgent {
            id: "broken".into(),
            name: "Broken".into(),
            description: "d".into(),
            endpoint_url: "http://p/a2a".into(),
            card_url: format!("{}/missing.json", server.uri()),
            tags: vec![],
            ttl_seconds: None,
            policy: None,
            requires_approval: false,
        };
        assert!(build_seed_registrations(&[ok_agent, bad_card], &client)
            .await
            .is_err());
    }
}
