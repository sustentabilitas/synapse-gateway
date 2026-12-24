//! Admin surface: register/deregister A2A agents in the `A2aRegistry`.
//! Mirrors `synapse_mcp::admin`'s register/deregister shape.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};

use crate::registry::{is_valid_agent_id, normalize_policy, A2aRegistration, A2aRegistry};
use crate::types::RegisterA2aAgentRequest;

pub fn a2a_admin_router(registry: Arc<A2aRegistry>) -> Router {
    Router::new()
        .route("/internal/a2a/agents", post(register_agent))
        .route(
            "/internal/a2a/agents/{id}",
            axum::routing::delete(deregister_agent),
        )
        .with_state(registry)
}

async fn register_agent(
    State(registry): State<Arc<A2aRegistry>>,
    Json(req): Json<RegisterA2aAgentRequest>,
) -> StatusCode {
    if !is_valid_agent_id(&req.id) {
        return StatusCode::BAD_REQUEST;
    }
    let _ = registry.try_register(A2aRegistration {
        id: req.id,
        name: req.name,
        description: req.description,
        endpoint_url: req.endpoint_url,
        card_url: req.card_url,
        tags: req.tags,
        card: req.card,
        ttl: req.ttl_seconds.map(Duration::from_secs),
        policy: normalize_policy(req.policy),
        requires_approval: req.requires_approval,
    });
    StatusCode::NO_CONTENT
}

async fn deregister_agent(
    State(registry): State<Arc<A2aRegistry>>,
    Path(id): Path<String>,
) -> StatusCode {
    registry.deregister(&id);
    StatusCode::NO_CONTENT
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    #[tokio::test]
    async fn register_then_deregister_updates_registry() {
        let registry = Arc::new(A2aRegistry::new());
        let app = a2a_admin_router(registry.clone());

        let body = serde_json::json!({
            "id": "ghg-emissions",
            "name": "GHG Emissions",
            "description": "d",
            "endpoint_url": "http://ploutonion/a2a/agents/ghg-emissions",
            "card_url": "http://ploutonion/a2a/agents/ghg-emissions/.well-known/agent-card.json",
            "tags": ["ghg"],
            "card": {"name": "GHG", "skills": []},
            "ttl_seconds": 3600
        })
        .to_string();
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/internal/a2a/agents")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
        let _ = resp.into_body().collect().await;
        assert!(registry.resolve("ghg-emissions").is_some());

        let resp = app
            .oneshot(
                axum::http::Request::builder()
                    .method("DELETE")
                    .uri("/internal/a2a/agents/ghg-emissions")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
        let _ = resp.into_body().collect().await;
        assert!(registry.resolve("ghg-emissions").is_none());
    }

    #[tokio::test]
    async fn re_register_same_id_returns_204_and_keeps_first() {
        let registry = Arc::new(A2aRegistry::new());
        let app = a2a_admin_router(registry.clone());

        let first = serde_json::json!({
            "id": "ghg-emissions",
            "name": "First",
            "description": "d",
            "endpoint_url": "http://ploutonion/a2a/agents/ghg-emissions",
            "card_url": "http://ploutonion/a2a/agents/ghg-emissions/.well-known/agent-card.json",
            "tags": ["ghg"],
            "card": {"name": "First", "skills": []}
        })
        .to_string();
        let second = serde_json::json!({
            "id": "ghg-emissions",
            "name": "Second",
            "description": "d2",
            "endpoint_url": "http://other/a2a",
            "card_url": "http://other/card.json",
            "tags": ["x"],
            "card": {"name": "Second", "skills": []}
        })
        .to_string();

        for body in [first, second] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri("/internal/a2a/agents")
                        .header("content-type", "application/json")
                        .body(axum::body::Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NO_CONTENT);
            let _ = resp.into_body().collect().await;
        }

        let agent = registry.resolve("ghg-emissions").unwrap();
        assert_eq!(agent.name, "First");
        assert_eq!(
            agent.endpoint_url,
            "http://ploutonion/a2a/agents/ghg-emissions"
        );
        assert_eq!(agent.card["name"], "First");
    }

    #[tokio::test]
    async fn register_normalizes_policy_metadata() {
        let registry = Arc::new(A2aRegistry::new());
        let app = a2a_admin_router(registry.clone());

        let with_policy = serde_json::json!({
            "id": "policy-agent",
            "name": "Policy Agent",
            "description": "d",
            "endpoint_url": "http://ploutonion/a2a/agents/policy-agent",
            "card_url": "http://ploutonion/card.json",
            "tags": [],
            "card": {"name": "Policy Agent", "skills": []},
            "policy": "  pii-redaction  "
        })
        .to_string();
        let blank_policy = serde_json::json!({
            "id": "blank-policy-agent",
            "name": "Blank Policy Agent",
            "description": "d",
            "endpoint_url": "http://ploutonion/a2a/agents/blank-policy-agent",
            "card_url": "http://ploutonion/card.json",
            "tags": [],
            "card": {"name": "Blank Policy Agent", "skills": []},
            "policy": "   \t  "
        })
        .to_string();

        for body in [with_policy, blank_policy] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri("/internal/a2a/agents")
                        .header("content-type", "application/json")
                        .body(axum::body::Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NO_CONTENT);
            let _ = resp.into_body().collect().await;
        }

        assert_eq!(
            registry.resolve("policy-agent").and_then(|a| a.policy),
            Some("pii-redaction".into())
        );
        assert_eq!(
            registry
                .resolve("blank-policy-agent")
                .and_then(|a| a.policy),
            None
        );
    }

    #[tokio::test]
    async fn register_rejects_unsafe_agent_ids_with_400() {
        let registry = Arc::new(A2aRegistry::new());
        let app = a2a_admin_router(registry.clone());

        for bad_id in [
            "",
            ".",
            "..",
            "../v1/chat/completions",
            "ghg?x=1",
            "ghg#frag",
        ] {
            let body = serde_json::json!({
                "id": bad_id,
                "name": "Bad Agent",
                "description": "d",
                "endpoint_url": "http://ploutonion/a2a",
                "card_url": "http://ploutonion/card.json",
                "tags": [],
                "card": {"name": "Bad Agent", "skills": []}
            })
            .to_string();

            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri("/internal/a2a/agents")
                        .header("content-type", "application/json")
                        .body(axum::body::Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "expected 400 for unsafe agent id {bad_id:?}"
            );
            let _ = resp.into_body().collect().await;
        }
        assert!(registry.list().is_empty());
    }
}
