//! Public A2A discovery surface: catalog, agent card, and resolve.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::header::HOST;
use axum::http::uri::Authority;
use axum::http::{Extensions, HeaderMap, StatusCode, Uri};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::Value;

use crate::registry::{A2aRegistry, RegisteredA2aAgent};
use crate::types::{A2aCatalog, A2aCatalogEntry, A2aResolveResponse};

/// Inserted into HTTP request extensions by TLS listeners (such as
/// `synapse-gateway`'s `serve_tls`) so derived discovery URLs use `https://`
/// when `public_base_url` is unset.
#[derive(Debug, Clone, Copy, Default)]
pub struct A2aHttpsExtension;

#[derive(Debug, Clone, Default)]
pub struct A2aPublicOptions {
    /// When `true`, rewrite `endpoint_url`, `card_url`, and `card["url"]`
    /// to point at `{base}/a2a/agents/{id}` instead of the upstream origin.
    pub rewrite_urls: bool,
    /// Canonical public gateway origin (e.g. `https://gateway.acme.internal`).
    /// Trailing `/` is trimmed. Must be a valid `http`/`https` URL with no
    /// userinfo, query, or fragment.
    pub public_base_url: Option<String>,
    /// Default scheme (`https` vs `http`) when `public_base_url` is `None`
    /// and `A2aHttpsExtension` is absent.
    pub default_https: bool,
    /// When `true`, the served card's `capabilities.pushNotifications` and
    /// `capabilities.stateTransitionHistory` are forced to `true`,
    /// regardless of what the upstream agent's own card declares.
    ///
    /// This is for `synapse-gateway`'s `Broker` mode only (spec §5.2/§5.14):
    /// there, the card describes *the endpoint the client will actually
    /// call* — the gateway itself, which genuinely provides push
    /// notifications (Milestone 2) and resumable streaming via
    /// `tasks/resubscribe` (Milestone 3) regardless of whether the
    /// upstream agent does. A conformant A2A SDK will not call
    /// `tasks/pushNotificationConfig/set` or `tasks/resubscribe` against
    /// an agent whose card says `false`, so leaving these untouched would
    /// make those features unreachable by standard clients. Defaults to
    /// `false` so the standalone `synapse-a2a` crate (which brokers
    /// neither) and its own test suite are unchanged.
    pub declare_task_capabilities: bool,
}

#[derive(Clone)]
struct PublicState {
    registry: Arc<A2aRegistry>,
    options: A2aPublicOptions,
}

/// Validate and normalize a configured `public_base_url` (`http` or `https`,
/// non-empty host, no userinfo, query, fragment, or backslash, with trailing
/// `/` trimmed).
pub fn validate_public_base_url(raw: &str) -> anyhow::Result<String> {
    anyhow::ensure!(!raw.is_empty(), "public_base_url must not be empty");
    anyhow::ensure!(
        !raw.chars().any(|c| c.is_whitespace() || c.is_control()),
        "public_base_url must not contain whitespace or control characters"
    );
    anyhow::ensure!(
        !raw.contains(['?', '#', '\\']),
        "public_base_url must not contain query, fragment, or backslash"
    );

    let after_scheme = if raw.len() >= 8 && raw.as_bytes()[..8].eq_ignore_ascii_case(b"https://") {
        raw.get(8..).unwrap_or_default()
    } else if raw.len() >= 7 && raw.as_bytes()[..7].eq_ignore_ascii_case(b"http://") {
        raw.get(7..).unwrap_or_default()
    } else {
        anyhow::bail!("public_base_url must use http:// or https:// scheme");
    };
    anyhow::ensure!(
        !after_scheme.is_empty() && !after_scheme.starts_with('/'),
        "public_base_url must have a non-empty host"
    );
    let authority_part = after_scheme.split('/').next().unwrap_or_default();
    anyhow::ensure!(
        !authority_part.contains('@'),
        "public_base_url must not contain userinfo"
    );

    let parsed =
        url::Url::parse(raw).map_err(|e| anyhow::anyhow!("invalid public_base_url: {e}"))?;
    anyhow::ensure!(
        matches!(parsed.scheme(), "http" | "https"),
        "public_base_url must use http or https scheme"
    );
    anyhow::ensure!(
        parsed.host_str().is_some_and(|h| !h.is_empty()),
        "public_base_url must have a non-empty host"
    );
    anyhow::ensure!(
        parsed.username().is_empty() && parsed.password().is_none(),
        "public_base_url must not contain userinfo"
    );
    anyhow::ensure!(
        parsed.query().is_none() && parsed.fragment().is_none(),
        "public_base_url must not contain query or fragment"
    );

    Ok(parsed.as_str().trim_end_matches('/').to_owned())
}

pub fn a2a_public_router(registry: Arc<A2aRegistry>) -> Router {
    a2a_public_router_with_options(registry, A2aPublicOptions::default())
}

pub fn a2a_public_router_with_options(
    registry: Arc<A2aRegistry>,
    options: A2aPublicOptions,
) -> Router {
    Router::new()
        .route("/.well-known/a2a-agent-catalog.json", get(list_catalog))
        .route(
            "/a2a/agents/{id}/.well-known/agent-card.json",
            get(get_agent_card),
        )
        .route("/a2a/agents/{id}/resolve", get(resolve_agent))
        .with_state(PublicState { registry, options })
}

async fn list_catalog(
    State(state): State<PublicState>,
    headers: HeaderMap,
    uri: Uri,
    extensions: Extensions,
) -> Result<Json<A2aCatalog>, StatusCode> {
    let base = resolve_base_url(&state.options, &headers, &uri, &extensions)?;
    let agents = state
        .registry
        .list()
        .into_iter()
        .map(|agent| to_catalog_entry(agent, base.as_deref()))
        .collect();
    Ok(Json(A2aCatalog {
        version: "1.0".into(),
        agents,
    }))
}

async fn get_agent_card(
    State(state): State<PublicState>,
    headers: HeaderMap,
    uri: Uri,
    extensions: Extensions,
    Path(id): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    let base = resolve_base_url(&state.options, &headers, &uri, &extensions)?;
    let mut agent = state.registry.resolve(&id).ok_or(StatusCode::NOT_FOUND)?;
    if let Some(base) = base {
        let proxied_endpoint = proxied_endpoint_url(&base, &agent.id);
        rewrite_card_url(&mut agent.card, proxied_endpoint);
    }
    if state.options.declare_task_capabilities {
        rewrite_card_capabilities(&mut agent.card);
    }
    Ok(Json(agent.card))
}

async fn resolve_agent(
    State(state): State<PublicState>,
    headers: HeaderMap,
    uri: Uri,
    extensions: Extensions,
    Path(id): Path<String>,
) -> Result<Json<A2aResolveResponse>, StatusCode> {
    let base = resolve_base_url(&state.options, &headers, &uri, &extensions)?;
    let agent = state.registry.resolve(&id).ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(to_resolve_response(
        agent,
        base.as_deref(),
        state.options.declare_task_capabilities,
    )))
}

fn resolve_base_url(
    options: &A2aPublicOptions,
    headers: &HeaderMap,
    uri: &Uri,
    extensions: &Extensions,
) -> Result<Option<String>, StatusCode> {
    if !options.rewrite_urls {
        return Ok(None);
    }

    if let Some(raw) = options.public_base_url.as_deref() {
        let base = validate_public_base_url(raw).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        return Ok(Some(base));
    }

    let uri_https = match uri.scheme_str() {
        Some(s) if s.eq_ignore_ascii_case("https") => true,
        Some(s) if s.eq_ignore_ascii_case("http") => false,
        Some(_) => return Err(StatusCode::BAD_REQUEST),
        None => false,
    };

    let scheme =
        if extensions.get::<A2aHttpsExtension>().is_some() || uri_https || options.default_https {
            "https"
        } else {
            "http"
        };

    let mut host_values = headers.get_all(HOST).iter();
    let host_authority = match (host_values.next(), host_values.next()) {
        (None, _) => None,
        (Some(_), Some(_)) => return Err(StatusCode::BAD_REQUEST),
        (Some(val), None) => {
            let raw = val.to_str().map_err(|_| StatusCode::BAD_REQUEST)?;
            Some(validate_authority(raw)?)
        }
    };

    let uri_authority = match uri.authority() {
        Some(auth) => Some(validate_authority(auth.as_str())?),
        None => None,
    };

    let authority = match (host_authority, uri_authority) {
        (Some(h), Some(u)) => {
            if !h.eq_ignore_ascii_case(&u) {
                return Err(StatusCode::BAD_REQUEST);
            }
            h
        }
        (Some(h), None) => h,
        (None, Some(u)) => u,
        (None, None) => "localhost".to_owned(),
    };

    Ok(Some(format!("{scheme}://{authority}")))
}

fn validate_authority(raw: &str) -> Result<String, StatusCode> {
    if raw.is_empty()
        || raw.ends_with(':')
        || raw.bytes().any(|b| {
            b <= 0x20 || b >= 0x7f || matches!(b, b'/' | b'?' | b'#' | b'@' | b'\\' | b'%')
        })
    {
        return Err(StatusCode::BAD_REQUEST);
    }

    let auth = raw
        .parse::<Authority>()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    if auth.host().is_empty() || !auth.as_str().eq_ignore_ascii_case(raw) {
        return Err(StatusCode::BAD_REQUEST);
    }

    let parsed = url::Url::parse(&format!("http://{raw}")).map_err(|_| StatusCode::BAD_REQUEST)?;
    if parsed.host_str().is_none_or(str::is_empty)
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.path() != "/"
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(StatusCode::BAD_REQUEST);
    }

    Ok(auth.as_str().to_ascii_lowercase())
}

fn proxied_endpoint_url(base: &str, id: &str) -> String {
    format!("{base}/a2a/agents/{id}")
}

fn proxied_card_url(base: &str, id: &str) -> String {
    format!("{base}/a2a/agents/{id}/.well-known/agent-card.json")
}

fn rewrite_card_url(card: &mut Value, proxied_endpoint: String) {
    if let Value::Object(map) = card {
        map.insert("url".to_owned(), Value::String(proxied_endpoint));
    }
}

/// Forces `capabilities.pushNotifications` and
/// `capabilities.stateTransitionHistory` to `true` on `card`, regardless of
/// what the upstream agent declared — see
/// [`A2aPublicOptions::declare_task_capabilities`]. Preserves every other
/// field already under `capabilities` (and the rest of the card) when
/// `capabilities` is already an object; creates it when absent or not an
/// object, carrying only these two keys.
fn rewrite_card_capabilities(card: &mut Value) {
    let Value::Object(map) = card else {
        return;
    };
    match map.get_mut("capabilities") {
        Some(Value::Object(capabilities)) => {
            capabilities.insert("pushNotifications".to_owned(), Value::Bool(true));
            capabilities.insert("stateTransitionHistory".to_owned(), Value::Bool(true));
        }
        _ => {
            map.insert(
                "capabilities".to_owned(),
                serde_json::json!({
                    "pushNotifications": true,
                    "stateTransitionHistory": true,
                }),
            );
        }
    }
}

fn to_catalog_entry(agent: RegisteredA2aAgent, base: Option<&str>) -> A2aCatalogEntry {
    let (endpoint_url, card_url) = match base {
        Some(base) => (
            proxied_endpoint_url(base, &agent.id),
            proxied_card_url(base, &agent.id),
        ),
        None => (agent.endpoint_url, agent.card_url),
    };
    A2aCatalogEntry {
        id: agent.id,
        name: agent.name,
        description: agent.description,
        card_url,
        endpoint_url,
        tags: agent.tags,
    }
}

fn to_resolve_response(
    mut agent: RegisteredA2aAgent,
    base: Option<&str>,
    declare_task_capabilities: bool,
) -> A2aResolveResponse {
    let (endpoint_url, card_url) = match base {
        Some(base) => {
            let proxied_endpoint = proxied_endpoint_url(base, &agent.id);
            let proxied_card = proxied_card_url(base, &agent.id);
            rewrite_card_url(&mut agent.card, proxied_endpoint.clone());
            (proxied_endpoint, proxied_card)
        }
        None => (agent.endpoint_url, agent.card_url),
    };
    if declare_task_capabilities {
        rewrite_card_capabilities(&mut agent.card);
    }
    A2aResolveResponse {
        id: agent.id,
        endpoint_url,
        card_url,
        card: agent.card,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn sample_card() -> Value {
        serde_json::json!({
            "name": "GHG",
            "description": "d",
            "url": "http://ploutonion/a2a/agents/ghg-emissions",
            "version": "1.0",
            "skills": [],
            // Deliberately `false` for both: the upstream agent declares
            // neither capability itself, so a test asserting `true` here
            // under `declare_task_capabilities` actually proves the
            // gateway's own override fired, rather than merely echoing an
            // upstream card that already said `true`.
            "capabilities": {
                "pushNotifications": false,
                "stateTransitionHistory": false
            }
        })
    }

    fn register_sample(registry: &A2aRegistry) {
        use crate::registry::A2aRegistration;
        let _ = registry.try_register(A2aRegistration {
            id: "ghg-emissions".into(),
            name: "GHG Emissions".into(),
            description: "d".into(),
            endpoint_url: "http://ploutonion/a2a/agents/ghg-emissions".into(),
            card_url: "http://ploutonion/a2a/agents/ghg-emissions/.well-known/agent-card.json"
                .into(),
            tags: vec!["ghg".into()],
            card: sample_card(),
            ttl: None,
            policy: Some("strict-ghg".into()),
            requires_approval: false,
        });
    }

    #[tokio::test]
    async fn catalog_lists_registered_agents() {
        let registry = Arc::new(A2aRegistry::new());
        register_sample(&registry);
        let app = a2a_public_router(registry);

        let resp = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/.well-known/a2a-agent-catalog.json")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let catalog: A2aCatalog = serde_json::from_slice(&body).unwrap();
        assert_eq!(catalog.version, "1.0");
        assert_eq!(catalog.agents.len(), 1);
        assert_eq!(catalog.agents[0].id, "ghg-emissions");
        assert_eq!(
            catalog.agents[0].endpoint_url,
            "http://ploutonion/a2a/agents/ghg-emissions"
        );
    }

    #[tokio::test]
    async fn card_and_resolve_return_404_when_missing() {
        let registry = Arc::new(A2aRegistry::new());
        let app = a2a_public_router(registry);

        let card_resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/a2a/agents/missing/.well-known/agent-card.json")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(card_resp.status(), StatusCode::NOT_FOUND);
        let _ = card_resp.into_body().collect().await;

        let resolve_resp = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/a2a/agents/missing/resolve")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resolve_resp.status(), StatusCode::NOT_FOUND);
        let _ = resolve_resp.into_body().collect().await;
    }

    #[test]
    fn validate_public_base_url_accepts_valid_and_rejects_malformed() {
        assert_eq!(
            validate_public_base_url("https://gw.acme.internal/").unwrap(),
            "https://gw.acme.internal"
        );
        assert_eq!(
            validate_public_base_url("http://127.0.0.1:8080/").unwrap(),
            "http://127.0.0.1:8080"
        );

        for invalid in [
            "",
            "ftp://gw.acme.internal",
            "https://",
            "http:///evil.local",
            "https://user:pass@gw.acme.internal",
            "https://@gw.acme.internal",
            "https://gw.acme.internal?foo=bar",
            "https://gw.acme.internal?",
            "https://gw.acme.internal#frag",
            "https://gw.acme.internal#",
            "https://gw.acme.internal\\evil",
            "https://gw.acme.internal /x",
        ] {
            assert!(
                validate_public_base_url(invalid).is_err(),
                "expected {invalid:?} to be rejected"
            );
        }
    }

    #[tokio::test]
    async fn rewrite_with_public_base_url_rewrites_all_endpoints_without_mutating_registry() {
        let registry = Arc::new(A2aRegistry::new());
        register_sample(&registry);
        let app = a2a_public_router_with_options(
            registry.clone(),
            A2aPublicOptions {
                rewrite_urls: true,
                public_base_url: Some("https://gw.acme.internal/".into()),
                default_https: false,
                declare_task_capabilities: false,
            },
        );

        let expected_endpoint = "https://gw.acme.internal/a2a/agents/ghg-emissions";
        let expected_card_url =
            "https://gw.acme.internal/a2a/agents/ghg-emissions/.well-known/agent-card.json";

        // 1. Catalog
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/.well-known/a2a-agent-catalog.json")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let catalog_bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let catalog_raw: Value = serde_json::from_slice(&catalog_bytes).unwrap();
        assert!(catalog_raw["agents"][0].get("policy").is_none());
        let catalog: A2aCatalog = serde_json::from_slice(&catalog_bytes).unwrap();
        assert_eq!(catalog.agents[0].endpoint_url, expected_endpoint);
        assert_eq!(catalog.agents[0].card_url, expected_card_url);

        // 2. Agent card
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/a2a/agents/ghg-emissions/.well-known/agent-card.json")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let card_bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let card: Value = serde_json::from_slice(&card_bytes).unwrap();
        assert_eq!(card["url"], expected_endpoint);
        assert!(card.get("policy").is_none());

        // 3. Resolve
        let resp = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/a2a/agents/ghg-emissions/resolve")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let resolve_bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let resolve_raw: Value = serde_json::from_slice(&resolve_bytes).unwrap();
        assert!(resolve_raw.get("policy").is_none());
        let resolved: A2aResolveResponse = serde_json::from_slice(&resolve_bytes).unwrap();
        assert_eq!(resolved.endpoint_url, expected_endpoint);
        assert_eq!(resolved.card_url, expected_card_url);
        assert_eq!(resolved.card["url"], expected_endpoint);

        // In-memory registry retains private upstream URLs and policy.
        let stored = registry.resolve("ghg-emissions").unwrap();
        assert_eq!(
            stored.endpoint_url,
            "http://ploutonion/a2a/agents/ghg-emissions"
        );
        assert_eq!(
            stored.card_url,
            "http://ploutonion/a2a/agents/ghg-emissions/.well-known/agent-card.json"
        );
        assert_eq!(
            stored.card["url"],
            "http://ploutonion/a2a/agents/ghg-emissions"
        );
        assert_eq!(stored.policy.as_deref(), Some("strict-ghg"));
    }

    #[tokio::test]
    async fn rewrite_from_host_header_extension_fallback_and_rejects_bad_hosts() {
        let registry = Arc::new(A2aRegistry::new());
        register_sample(&registry);
        let app = a2a_public_router_with_options(
            registry,
            A2aPublicOptions {
                rewrite_urls: true,
                public_base_url: None,
                default_https: false,
                declare_task_capabilities: false,
            },
        );

        // Valid Host header -> http://gateway.local:8080
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/a2a/agents/ghg-emissions/resolve")
                    .header("host", "gateway.local:8080")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let resolved: A2aResolveResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            resolved.endpoint_url,
            "http://gateway.local:8080/a2a/agents/ghg-emissions"
        );
        assert_eq!(
            resolved.card_url,
            "http://gateway.local:8080/a2a/agents/ghg-emissions/.well-known/agent-card.json"
        );
        assert_eq!(
            resolved.card["url"],
            "http://gateway.local:8080/a2a/agents/ghg-emissions"
        );

        // A2aHttpsExtension switches scheme to https://
        let mut tls_req = axum::http::Request::builder()
            .uri("/a2a/agents/ghg-emissions/resolve")
            .header("host", "gateway.local:8443")
            .body(axum::body::Body::empty())
            .unwrap();
        tls_req.extensions_mut().insert(A2aHttpsExtension);
        let resp = app.clone().oneshot(tls_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let resolved: A2aResolveResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            resolved.endpoint_url,
            "https://gateway.local:8443/a2a/agents/ghg-emissions"
        );

        // Absent Host and relative URI falls back to http://localhost
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/a2a/agents/ghg-emissions/resolve")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let resolved: A2aResolveResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            resolved.endpoint_url,
            "http://localhost/a2a/agents/ghg-emissions"
        );

        // Malformed Host header -> 400 Bad Request
        for bad_host in [
            "evil.local/ hijack?",
            "user@evil.local",
            "evil.local\\path",
            "evil.local#frag",
            "gateway.local:",
            "%67ateway.local",
            "",
        ] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .uri("/.well-known/a2a-agent-catalog.json")
                        .header("host", bad_host)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "expected 400 for Host: {bad_host:?}"
            );
            let _ = resp.into_body().collect().await;
        }

        // Duplicate Host headers -> 400 Bad Request
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/.well-known/a2a-agent-catalog.json")
                    .header("host", "gateway.local:8080")
                    .header("host", "evil.local:8080")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let _ = resp.into_body().collect().await;

        // Mismatched Host header vs URI authority -> 400 Bad Request
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("http://gateway.local:8080/.well-known/a2a-agent-catalog.json")
                    .header("host", "other.local:8080")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let _ = resp.into_body().collect().await;

        // HTTP/2 style :scheme + :authority in URI without Host header -> https://gw.example:8443
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("https://gw.example:8443/a2a/agents/ghg-emissions/resolve")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let resolved: A2aResolveResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            resolved.endpoint_url,
            "https://gw.example:8443/a2a/agents/ghg-emissions"
        );
        assert_eq!(
            resolved.card_url,
            "https://gw.example:8443/a2a/agents/ghg-emissions/.well-known/agent-card.json"
        );
        assert_eq!(
            resolved.card["url"],
            "https://gw.example:8443/a2a/agents/ghg-emissions"
        );

        // Non-HTTP(S) URI scheme -> 400 Bad Request
        let resp = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("ftp://gw.example:21/.well-known/a2a-agent-catalog.json")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let _ = resp.into_body().collect().await;
    }

    #[tokio::test]
    async fn rewrite_with_default_https_uses_https_without_extension() {
        let registry = Arc::new(A2aRegistry::new());
        register_sample(&registry);
        let app = a2a_public_router_with_options(
            registry,
            A2aPublicOptions {
                rewrite_urls: true,
                public_base_url: None,
                default_https: true,
                declare_task_capabilities: false,
            },
        );

        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/a2a/agents/ghg-emissions/resolve")
                    .header("host", "gateway.local:8443")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let resolved: A2aResolveResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            resolved.endpoint_url,
            "https://gateway.local:8443/a2a/agents/ghg-emissions"
        );

        // Fallback without Host also uses https://localhost when default_https is true.
        let resp = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/a2a/agents/ghg-emissions/resolve")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let resolved: A2aResolveResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            resolved.endpoint_url,
            "https://localhost/a2a/agents/ghg-emissions"
        );
    }

    #[tokio::test]
    async fn invalid_configured_public_base_url_returns_500() {
        let registry = Arc::new(A2aRegistry::new());
        register_sample(&registry);
        let app = a2a_public_router_with_options(
            registry,
            A2aPublicOptions {
                rewrite_urls: true,
                public_base_url: Some("ftp://bad-scheme.local".into()),
                default_https: false,
                declare_task_capabilities: false,
            },
        );

        let resp = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/.well-known/a2a-agent-catalog.json")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    /// Task 12: a card served with `declare_task_capabilities: true` must
    /// declare both `capabilities.pushNotifications` and
    /// `capabilities.stateTransitionHistory` as `true` on the
    /// `.well-known/agent-card.json` and `resolve` surfaces, even though
    /// [`sample_card`]'s own upstream fixture says `false` for both — a
    /// client must be able to call `tasks/pushNotificationConfig/set` and
    /// `tasks/resubscribe` against this served card.
    #[tokio::test]
    async fn broker_mode_card_declares_push_notifications_and_history() {
        let registry = Arc::new(A2aRegistry::new());
        register_sample(&registry);
        let app = a2a_public_router_with_options(
            registry,
            A2aPublicOptions {
                rewrite_urls: true,
                public_base_url: Some("https://gw.acme.internal/".into()),
                default_https: false,
                declare_task_capabilities: true,
            },
        );

        let card_resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/a2a/agents/ghg-emissions/.well-known/agent-card.json")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(card_resp.status(), StatusCode::OK);
        let card_bytes = card_resp.into_body().collect().await.unwrap().to_bytes();
        let card: Value = serde_json::from_slice(&card_bytes).unwrap();
        assert_eq!(card["capabilities"]["pushNotifications"], true);
        assert_eq!(card["capabilities"]["stateTransitionHistory"], true);

        let resolve_resp = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/a2a/agents/ghg-emissions/resolve")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resolve_resp.status(), StatusCode::OK);
        let resolve_bytes = resolve_resp.into_body().collect().await.unwrap().to_bytes();
        let resolved: A2aResolveResponse = serde_json::from_slice(&resolve_bytes).unwrap();
        assert_eq!(resolved.card["capabilities"]["pushNotifications"], true);
        assert_eq!(
            resolved.card["capabilities"]["stateTransitionHistory"],
            true
        );
    }

    /// Task 12: with `declare_task_capabilities: false` (the default — what
    /// `synapse-gateway` sets for `TasksMode::Mirror` and `Disabled`), the
    /// upstream card's own `false` declaration passes through untouched on
    /// both surfaces, since Synapse provides neither capability in those
    /// modes.
    #[tokio::test]
    async fn mirror_and_disabled_modes_leave_card_capabilities_untouched() {
        let registry = Arc::new(A2aRegistry::new());
        register_sample(&registry);
        let app = a2a_public_router_with_options(
            registry,
            A2aPublicOptions {
                rewrite_urls: true,
                public_base_url: Some("https://gw.acme.internal/".into()),
                default_https: false,
                declare_task_capabilities: false,
            },
        );

        let card_resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/a2a/agents/ghg-emissions/.well-known/agent-card.json")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let card_bytes = card_resp.into_body().collect().await.unwrap().to_bytes();
        let card: Value = serde_json::from_slice(&card_bytes).unwrap();
        assert_eq!(card["capabilities"]["pushNotifications"], false);
        assert_eq!(card["capabilities"]["stateTransitionHistory"], false);

        let resolve_resp = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/a2a/agents/ghg-emissions/resolve")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let resolve_bytes = resolve_resp.into_body().collect().await.unwrap().to_bytes();
        let resolved: A2aResolveResponse = serde_json::from_slice(&resolve_bytes).unwrap();
        assert_eq!(resolved.card["capabilities"]["pushNotifications"], false);
        assert_eq!(
            resolved.card["capabilities"]["stateTransitionHistory"],
            false
        );
    }

    /// Task 12: capability rewriting must only ever touch
    /// `capabilities.pushNotifications`/`stateTransitionHistory` — every
    /// other field (`name`, `skills`, the rewritten `url`) is unaffected,
    /// and URL rewriting itself still runs exactly as it does without
    /// `declare_task_capabilities`.
    #[tokio::test]
    async fn capability_rewriting_does_not_disturb_other_card_fields() {
        let registry = Arc::new(A2aRegistry::new());
        register_sample(&registry);
        let app = a2a_public_router_with_options(
            registry,
            A2aPublicOptions {
                rewrite_urls: true,
                public_base_url: Some("https://gw.acme.internal/".into()),
                default_https: false,
                declare_task_capabilities: true,
            },
        );

        let card_resp = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/a2a/agents/ghg-emissions/.well-known/agent-card.json")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(card_resp.status(), StatusCode::OK);
        let card_bytes = card_resp.into_body().collect().await.unwrap().to_bytes();
        let card: Value = serde_json::from_slice(&card_bytes).unwrap();
        assert_eq!(card["name"], "GHG");
        assert_eq!(card["description"], "d");
        assert_eq!(card["version"], "1.0");
        assert_eq!(card["skills"], serde_json::json!([]));
        assert_eq!(
            card["url"],
            "https://gw.acme.internal/a2a/agents/ghg-emissions"
        );
        assert_eq!(card["capabilities"]["pushNotifications"], true);
        assert_eq!(card["capabilities"]["stateTransitionHistory"], true);
    }
}
