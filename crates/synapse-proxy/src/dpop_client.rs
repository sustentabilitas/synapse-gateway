//! Outbound RFC 8693 OAuth 2.0 Token Exchange + RFC 9449 DPoP proof signing manager.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aws_lc_rs::digest::{digest, SHA256};
use futures::StreamExt;
use parking_lot::Mutex;
use serde::Deserialize;
use synapse_identity::{
    canonical_htu, DpopSigner, IdentityError, TokenExchangeRequest, TokenExchangeResponse,
    GRANT_TYPE_TOKEN_EXCHANGE,
};
use url::Url;

use crate::config::ProxyDpopConfig;
use crate::context::ResolvedContext;
use crate::metrics::Metrics;

const REFRESH_MARGIN_SECS: u64 = 30;
const MAX_CACHE_ENTRIES: usize = 1024;
const MAX_TOKEN_URL_LEN: usize = 4096;
const MAX_TOKEN_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_OAUTH_ERROR_CHARS: usize = 256;

/// Errors produced during outbound DPoP token exchange or proof signing.
#[derive(Debug)]
pub enum DpopClientError {
    Identity(IdentityError),
    Transport(String),
    TokenEndpointRejected {
        status: u16,
        error: Option<String>,
        description: Option<String>,
    },
    InvalidResponse(String),
}

impl fmt::Display for DpopClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Identity(err) => write!(f, "DPoP identity error: {err}"),
            Self::Transport(msg) => write!(f, "token endpoint transport error: {msg}"),
            Self::TokenEndpointRejected {
                status,
                error,
                description,
            } => match (error.as_deref(), description.as_deref()) {
                (Some(code), Some(desc)) => {
                    write!(f, "token endpoint returned HTTP {status} ({code}: {desc})")
                }
                (Some(code), None) => write!(f, "token endpoint returned HTTP {status} ({code})"),
                _ => write!(f, "token endpoint returned HTTP {status}"),
            },
            Self::InvalidResponse(msg) => write!(f, "invalid token endpoint response: {msg}"),
        }
    }
}

impl std::error::Error for DpopClientError {}

impl From<IdentityError> for DpopClientError {
    fn from(value: IdentityError) -> Self {
        Self::Identity(value)
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct TokenCacheKey {
    tenant: Option<String>,
    user: Option<String>,
    subject_token_sha256: Option<[u8; 32]>,
}

impl fmt::Debug for TokenCacheKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenCacheKey")
            .field("tenant", &self.tenant)
            .field("user", &self.user)
            .field(
                "has_subject_token",
                &self.subject_token_sha256.as_ref().map(|_| true),
            )
            .finish()
    }
}

struct CachedAccessToken {
    access_token: String,
    refresh_at: Instant,
    inserted_seq: u64,
}

impl fmt::Debug for CachedAccessToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedAccessToken")
            .field("access_token", &"[REDACTED]")
            .field("refresh_at", &self.refresh_at)
            .finish()
    }
}

#[derive(Default)]
struct TokenCache {
    next_seq: u64,
    entries: HashMap<TokenCacheKey, CachedAccessToken>,
}

impl TokenCache {
    fn get_fresh(&self, key: &TokenCacheKey, now: Instant) -> Option<String> {
        self.entries
            .get(key)
            .filter(|entry| now < entry.refresh_at)
            .map(|entry| entry.access_token.clone())
    }

    fn insert(
        &mut self,
        key: TokenCacheKey,
        access_token: String,
        refresh_at: Instant,
        now: Instant,
        max_entries: usize,
    ) {
        let cap = max_entries.max(1);
        if !self.entries.contains_key(&key) && self.entries.len() >= cap {
            self.entries.retain(|_, entry| now < entry.refresh_at);
            while self.entries.len() >= cap {
                let oldest_key = self
                    .entries
                    .iter()
                    .min_by_key(|(_, entry)| (entry.refresh_at, entry.inserted_seq))
                    .map(|(k, _)| k.clone());
                if let Some(evict_key) = oldest_key {
                    self.entries.remove(&evict_key);
                } else {
                    break;
                }
            }
        }

        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        self.entries.insert(
            key,
            CachedAccessToken {
                access_token,
                refresh_at,
                inserted_seq: seq,
            },
        );
    }

    fn remove(&mut self, key: &TokenCacheKey) {
        self.entries.remove(key);
    }

    fn remove_if_matching(&mut self, key: &TokenCacheKey, rejected_token: &str) {
        if self
            .entries
            .get(key)
            .is_some_and(|entry| entry.access_token == rejected_token)
        {
            self.entries.remove(key);
        }
    }
}

type InflightMap = HashMap<TokenCacheKey, Arc<tokio::sync::Mutex<()>>>;

/// RAII handle that removes a per-key `inflight` slot once the last waiter drops it.
struct InflightSlotGuard<'a> {
    inflight: &'a Mutex<InflightMap>,
    key: TokenCacheKey,
    slot: Arc<tokio::sync::Mutex<()>>,
}

impl<'a> InflightSlotGuard<'a> {
    fn acquire_slot(inflight: &'a Mutex<InflightMap>, key: TokenCacheKey) -> Self {
        let slot = {
            let mut map = inflight.lock();
            Arc::clone(
                map.entry(key.clone())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        };
        Self {
            inflight,
            key,
            slot,
        }
    }
}

impl Drop for InflightSlotGuard<'_> {
    fn drop(&mut self) {
        let mut map = self.inflight.lock();
        if let Some(existing) = map.get(&self.key) {
            // `existing` in `map` (1) + `self.slot` (1) == 2 means no other task holds a clone.
            if Arc::ptr_eq(existing, &self.slot) && Arc::strong_count(&self.slot) == 2 {
                map.remove(&self.key);
            }
        }
    }
}

struct ResolvedTokenParams {
    key: TokenCacheKey,
    tenant: Option<String>,
    user: Option<String>,
    subject_token: Option<String>,
}

#[derive(Deserialize)]
struct OAuthErrorPayload {
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    error_description: Option<String>,
}

/// Manages an ephemeral in-RAM `ES256` DPoP keypair, bounded sender-constrained
/// access token cache, per-key RFC 8693 token exchanges, and per-request DPoP proof signing.
pub struct DpopTokenManager {
    signer: DpopSigner,
    config: ProxyDpopConfig,
    cache: Mutex<TokenCache>,
    inflight: Mutex<InflightMap>,
}

impl fmt::Debug for DpopTokenManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DpopTokenManager")
            .field("jkt", &self.signer.jkt())
            .field("token_url", &self.config.token_url)
            .field("cache", &"[REDACTED]")
            .finish()
    }
}

impl DpopTokenManager {
    /// Construct a new [`DpopTokenManager`], validating `config.token_url` per
    /// RFC 6749 §3.2 and RFC 9449 §4.2 and generating a fresh ephemeral P-256 keypair in RAM.
    pub fn new(mut config: ProxyDpopConfig) -> Result<Self, IdentityError> {
        config.token_url = validate_token_url(&config.token_url)?;
        let signer = DpopSigner::generate()?;
        Ok(Self {
            signer,
            config,
            cache: Mutex::new(TokenCache::default()),
            inflight: Mutex::new(HashMap::new()),
        })
    }

    /// Return the RFC 7638 JWK thumbprint (`jkt`) of this manager's ephemeral DPoP keypair.
    pub fn jkt(&self) -> &str {
        self.signer.jkt()
    }

    /// Return a fresh or cached DPoP-bound access token for `ctx`.
    ///
    /// Fast-path cache reads use a short-lived synchronous lock (never held across `.await`),
    /// while cache misses coalesce per `TokenCacheKey` so a slow exchange for one tenant
    /// never blocks other tenants.
    pub async fn get_or_exchange_token(
        &self,
        client: &reqwest::Client,
        ctx: &ResolvedContext,
        metrics: &Metrics,
    ) -> Result<String, DpopClientError> {
        let resolved = self.resolve_params(ctx);

        // 1. Lock-free-across-await fast path.
        if let Some(cached) = self.cache.lock().get_fresh(&resolved.key, Instant::now()) {
            return Ok(cached);
        }

        // 2. Per-key miss coalescing.
        let slot_guard = InflightSlotGuard::acquire_slot(&self.inflight, resolved.key.clone());
        let _per_key_lock = slot_guard.slot.lock().await;

        // Re-check cache in case a sibling waiter completed the exchange while we waited.
        if let Some(cached) = self.cache.lock().get_fresh(&resolved.key, Instant::now()) {
            return Ok(cached);
        }

        match self.exchange_remote(client, &resolved).await {
            Ok((access_token, expires_in)) => {
                metrics.token_exchange("ok");
                let fetched_at = Instant::now();
                let lifetime = compute_refresh_lifetime(expires_in);
                let refresh_at = fetched_at.checked_add(lifetime).unwrap_or(fetched_at);
                let mut cache = self.cache.lock();
                if lifetime > Duration::ZERO {
                    cache.insert(
                        resolved.key,
                        access_token.clone(),
                        refresh_at,
                        fetched_at,
                        MAX_CACHE_ENTRIES,
                    );
                } else {
                    cache.remove(&resolved.key);
                }
                Ok(access_token)
            }
            Err(err) => {
                metrics.token_exchange("error");
                Err(err)
            }
        }
    }

    /// Evict the cached token for `ctx` only if it matches `rejected_token` (compare-and-evict),
    /// ensuring a late `401` from an older token never evicts a freshly minted replacement.
    pub async fn invalidate_token(&self, ctx: &ResolvedContext, rejected_token: &str) {
        let resolved = self.resolve_params(ctx);
        self.cache
            .lock()
            .remove_if_matching(&resolved.key, rejected_token);
    }

    /// Sign a fresh single-use RFC 9449 DPoP proof (`htm`, `htu`, `ath`, fresh UUIDv4 `jti`)
    /// for an outbound HTTP attempt.
    pub fn sign_request_proof(
        &self,
        method: &str,
        url: &str,
        access_token: &str,
    ) -> Result<String, IdentityError> {
        self.signer.sign_proof(method, url, Some(access_token))
    }

    fn resolve_params(&self, ctx: &ResolvedContext) -> ResolvedTokenParams {
        let tenant = resolve_context_field(ctx, self.config.tenant_context_key.as_deref());
        let user = resolve_context_field(ctx, self.config.user_context_key.as_deref());
        let subject_token =
            resolve_context_field(ctx, self.config.subject_token_context_key.as_deref());
        let subject_token_sha256 = subject_token.as_deref().map(sha256_array);

        ResolvedTokenParams {
            key: TokenCacheKey {
                tenant: tenant.clone(),
                user: user.clone(),
                subject_token_sha256,
            },
            tenant,
            user,
            subject_token,
        }
    }

    async fn exchange_remote(
        &self,
        client: &reqwest::Client,
        resolved: &ResolvedTokenParams,
    ) -> Result<(String, u64), DpopClientError> {
        let mut child_span_and_scope = crate::tracing_otel::start_client_span(
            "oauth.token_exchange",
            vec![opentelemetry::KeyValue::new("http.request.method", "POST")],
        );
        let mut trace_headers = reqwest::header::HeaderMap::new();
        if let Some((_, ref child_scope)) = child_span_and_scope {
            child_scope
                .trace_context()
                .inject_into_headers(&mut trace_headers);
        }

        let res = match child_span_and_scope.as_ref().map(|(_, s)| s.clone()) {
            Some(scope) => {
                crate::tracing_otel::with_proxy_trace_scope(
                    scope,
                    self.exchange_remote_inner(client, resolved, trace_headers),
                )
                .await
            }
            None => {
                self.exchange_remote_inner(client, resolved, trace_headers)
                    .await
            }
        };

        if let Some((ref mut span, _)) = child_span_and_scope {
            match res {
                Ok((_, _, status_u16)) => {
                    span.set_attribute(opentelemetry::KeyValue::new(
                        "http.response.status_code",
                        i64::from(status_u16),
                    ));
                    span.finish_ok();
                }
                Err(ref err) => {
                    if let DpopClientError::TokenEndpointRejected { status, .. } = err {
                        span.set_attribute(opentelemetry::KeyValue::new(
                            "http.response.status_code",
                            i64::from(*status),
                        ));
                    }
                    span.finish_err(err.to_string());
                }
            }
        }

        res.map(|(tok, exp, _)| (tok, exp))
    }

    async fn exchange_remote_inner(
        &self,
        client: &reqwest::Client,
        resolved: &ResolvedTokenParams,
        trace_headers: reqwest::header::HeaderMap,
    ) -> Result<(String, u64, u16), DpopClientError> {
        // `sign_proof` runs `canonical_htu` internally (stripping any `?query` from `htu`
        // per RFC 9449 §4.2), while `client.post(&self.config.token_url)` preserves `?query`.
        let proof = self
            .signer
            .sign_proof("POST", &self.config.token_url, None)?;

        let req_body = TokenExchangeRequest {
            grant_type: GRANT_TYPE_TOKEN_EXCHANGE.to_string(),
            subject_token: resolved.subject_token.clone(),
            subject_token_type: resolved
                .subject_token
                .as_ref()
                .map(|_| self.config.subject_token_type.clone()),
            audience: non_blank(self.config.audience.as_deref()),
            scope: non_blank(self.config.scope.as_deref()),
            tenant: resolved.tenant.clone(),
            subject: resolved.user.clone(),
        };

        let resp = client
            .post(&self.config.token_url)
            .headers(trace_headers)
            .header("DPoP", proof)
            .form(&req_body)
            .send()
            .await
            .map_err(|e| DpopClientError::Transport(e.to_string()))?;

        let status = resp.status();
        let status_u16 = status.as_u16();
        let body_bytes = read_capped_body(resp, MAX_TOKEN_RESPONSE_BYTES).await?;

        if !status.is_success() {
            let parsed_err: Option<OAuthErrorPayload> = serde_json::from_slice(&body_bytes).ok();
            let error = parsed_err
                .as_ref()
                .and_then(|p| p.error.as_deref())
                .map(|s| truncate_chars(s, MAX_OAUTH_ERROR_CHARS));
            let description = parsed_err
                .as_ref()
                .and_then(|p| p.error_description.as_deref())
                .map(|s| truncate_chars(s, MAX_OAUTH_ERROR_CHARS));
            return Err(DpopClientError::TokenEndpointRejected {
                status: status_u16,
                error,
                description,
            });
        }

        let token_resp: TokenExchangeResponse = serde_json::from_slice(&body_bytes)
            .map_err(|e| DpopClientError::InvalidResponse(format!("malformed JSON: {e}")))?;

        if !token_resp.token_type.eq_ignore_ascii_case("dpop") {
            return Err(DpopClientError::InvalidResponse(format!(
                "expected token_type 'DPoP', got '{}'",
                truncate_chars(&token_resp.token_type, 64)
            )));
        }

        if token_resp.access_token.is_empty()
            || !token_resp
                .access_token
                .bytes()
                .all(|b| b.is_ascii_graphic())
        {
            return Err(DpopClientError::InvalidResponse(
                "token endpoint returned empty or non-ASCII-graphic access_token".into(),
            ));
        }

        if token_resp.expires_in == 0 {
            return Err(DpopClientError::InvalidResponse(
                "token endpoint returned expires_in = 0".into(),
            ));
        }

        Ok((token_resp.access_token, token_resp.expires_in, status_u16))
    }
}

/// Validate an OAuth 2.0 token endpoint URI per RFC 6749 §3.2 and RFC 9449 §4.2:
/// - `http` or `https` scheme
/// - non-empty host
/// - no userinfo (`user:pass@`)
/// - no `#fragment` (RFC 6749 §3.2)
/// - preserves `?query` for the HTTP POST while ensuring `canonical_htu` succeeds
fn validate_token_url(raw: &str) -> Result<String, IdentityError> {
    if raw.is_empty() || raw.len() > MAX_TOKEN_URL_LEN {
        return Err(IdentityError::InvalidDpop(format!(
            "DPoP token_url length must be 1..={MAX_TOKEN_URL_LEN} bytes"
        )));
    }

    let parsed = Url::parse(raw)
        .map_err(|e| IdentityError::InvalidDpop(format!("invalid DPoP token_url: {e}")))?;

    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(IdentityError::InvalidDpop(format!(
            "DPoP token_url scheme must be 'http' or 'https', got '{}'",
            parsed.scheme()
        )));
    }

    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(IdentityError::InvalidDpop(
            "DPoP token_url must not contain userinfo".into(),
        ));
    }

    if parsed.host_str().is_none_or(str::is_empty) {
        return Err(IdentityError::InvalidDpop(
            "DPoP token_url must contain a host".into(),
        ));
    }

    if parsed.fragment().is_some() {
        return Err(IdentityError::InvalidDpop(
            "DPoP token_url must not contain a URI fragment".into(),
        ));
    }

    // Ensure `canonical_htu` also accepts the URI without query/fragment.
    let _ = canonical_htu(parsed.as_str())?;
    Ok(parsed.to_string())
}

fn compute_refresh_lifetime(expires_in: u64) -> Duration {
    let secs = if expires_in <= REFRESH_MARGIN_SECS * 2 {
        expires_in / 2
    } else {
        expires_in - REFRESH_MARGIN_SECS
    };
    Duration::from_secs(secs)
}

fn resolve_context_field(ctx: &ResolvedContext, key_opt: Option<&str>) -> Option<String> {
    let key = key_opt?.trim();
    if key.is_empty() {
        return None;
    }
    let val = ctx.get(key)?.trim();
    if val.is_empty() {
        None
    } else {
        Some(val.to_string())
    }
}

fn non_blank(val: Option<&str>) -> Option<String> {
    val.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn sha256_array(input: &str) -> [u8; 32] {
    let d = digest(&SHA256, input.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(d.as_ref());
    out
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

async fn read_capped_body(
    resp: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, DpopClientError> {
    if let Some(len) = resp.content_length() {
        if len > max_bytes as u64 {
            return Err(DpopClientError::InvalidResponse(format!(
                "response Content-Length ({len}) exceeds {max_bytes} byte limit"
            )));
        }
    }

    let mut out = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res.map_err(|e| DpopClientError::Transport(e.to_string()))?;
        if out.len().saturating_add(chunk.len()) > max_bytes {
            return Err(DpopClientError::InvalidResponse(format!(
                "response body exceeds {max_bytes} byte limit"
            )));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::ContextStore;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use synapse_identity::DpopVerifier;
    use wiremock::matchers::{body_string_contains, method, path, query_param};
    use wiremock::{Mock, MockServer, Request as WiremockRequest, Respond, ResponseTemplate};

    fn sample_config(token_url: String) -> ProxyDpopConfig {
        ProxyDpopConfig {
            token_url,
            audience: Some("synapse-gateway".into()),
            scope: Some("llm:chat".into()),
            tenant_context_key: Some("tenant".into()),
            user_context_key: Some("user".into()),
            subject_token_context_key: Some("subject_jwt".into()),
            subject_token_type: "urn:ietf:params:oauth:token-type:access_token".into(),
        }
    }

    #[test]
    fn rejects_invalid_or_fragment_token_url_at_construction() {
        let err = DpopTokenManager::new(sample_config("ftp://bad-scheme/oauth/token".into()))
            .unwrap_err();
        assert!(err.to_string().contains("scheme"));

        let err_frag =
            DpopTokenManager::new(sample_config("https://sts.local/oauth/token#frag".into()))
                .unwrap_err();
        assert!(err_frag.to_string().contains("fragment"));
    }

    #[tokio::test]
    async fn preserves_token_url_query_on_post_while_stripping_query_from_dpop_htu() {
        let sts = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/token"))
            .and(query_param("version", "1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "at-query-ok",
                "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                "token_type": "DPoP",
                "expires_in": 300
            })))
            .expect(1)
            .mount(&sts)
            .await;

        let token_url = format!("{}/oauth/token?version=1", sts.uri());
        let mgr = DpopTokenManager::new(sample_config(token_url)).unwrap();
        let client = crate::http_client::build_http_client().unwrap();
        let (metrics, _reg) = Metrics::new().unwrap();
        let ctx = ContextStore::new(HashMap::from([("tenant".into(), "acme".into())])).resolve();

        let tok = mgr
            .get_or_exchange_token(&client, &ctx, &metrics)
            .await
            .unwrap();
        assert_eq!(tok, "at-query-ok");

        let received = sts.received_requests().await.unwrap();
        assert_eq!(received.len(), 1);
        let proof_hdr = received[0]
            .headers
            .get("dpop")
            .expect("DPoP header")
            .to_str()
            .unwrap();

        let verifier = DpopVerifier::default();
        let expected_htu_without_query = format!("{}/oauth/token", sts.uri());
        let verified = verifier
            .verify_proof(
                proof_hdr,
                "POST",
                &expected_htu_without_query,
                None,
                Some(mgr.jkt()),
            )
            .expect("valid RFC 9449 proof with query-stripped htu");
        assert_eq!(verified.htu, expected_htu_without_query);
    }

    #[test]
    fn debug_redacts_sensitive_fields() {
        let mgr =
            DpopTokenManager::new(sample_config("https://sts.local/oauth/token".into())).unwrap();
        let dbg = format!("{mgr:?}");
        assert!(dbg.contains("[REDACTED]"));
        assert!(dbg.contains("https://sts.local/oauth/token"));
    }

    #[test]
    fn refresh_lifetime_handles_standard_and_short_ttls() {
        assert_eq!(compute_refresh_lifetime(300), Duration::from_secs(270));
        assert_eq!(compute_refresh_lifetime(61), Duration::from_secs(31));
        assert_eq!(compute_refresh_lifetime(60), Duration::from_secs(30));
        assert_eq!(compute_refresh_lifetime(10), Duration::from_secs(5));
        assert_eq!(compute_refresh_lifetime(1), Duration::from_secs(0));
    }

    #[test]
    fn token_cache_evicts_expired_and_oldest_when_bounded() {
        let mut cache = TokenCache::default();
        let now = Instant::now();

        for i in 0..4 {
            let key = TokenCacheKey {
                tenant: Some(format!("t-{i}")),
                user: None,
                subject_token_sha256: None,
            };
            cache.insert(
                key,
                format!("tok-{i}"),
                now + Duration::from_secs(10 + i as u64),
                now,
                3,
            );
        }

        assert_eq!(cache.entries.len(), 3);
        assert!(cache
            .get_fresh(
                &TokenCacheKey {
                    tenant: Some("t-0".into()),
                    user: None,
                    subject_token_sha256: None,
                },
                now,
            )
            .is_none());
        assert_eq!(
            cache.get_fresh(
                &TokenCacheKey {
                    tenant: Some("t-3".into()),
                    user: None,
                    subject_token_sha256: None,
                },
                now,
            ),
            Some("tok-3".into())
        );
    }

    #[tokio::test]
    async fn compare_and_evict_invalidation_preserves_newer_token() {
        let seq = Arc::new(AtomicUsize::new(0));
        struct SeqResponder(Arc<AtomicUsize>);
        impl Respond for SeqResponder {
            fn respond(&self, _req: &WiremockRequest) -> ResponseTemplate {
                let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "access_token": format!("token_v{n}"),
                    "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                    "token_type": "DPoP",
                    "expires_in": 300
                }))
            }
        }

        let sts = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/token"))
            .respond_with(SeqResponder(seq.clone()))
            .mount(&sts)
            .await;

        let mgr =
            DpopTokenManager::new(sample_config(format!("{}/oauth/token", sts.uri()))).unwrap();
        let client = crate::http_client::build_http_client().unwrap();
        let (metrics, _reg) = Metrics::new().unwrap();
        let ctx = ContextStore::new(HashMap::from([
            ("tenant".into(), "acme".into()),
            ("user".into(), "alice".into()),
        ]))
        .resolve();

        let v1 = mgr
            .get_or_exchange_token(&client, &ctx, &metrics)
            .await
            .unwrap();
        assert_eq!(v1, "token_v1");

        // Matching invalidation evicts `token_v1`, causing the next lookup to mint `token_v2`.
        mgr.invalidate_token(&ctx, "token_v1").await;
        let v2 = mgr
            .get_or_exchange_token(&client, &ctx, &metrics)
            .await
            .unwrap();
        assert_eq!(v2, "token_v2");
        assert_eq!(seq.load(Ordering::SeqCst), 2);

        // Stale invalidation for `token_v1` MUST NOT evict `token_v2`!
        mgr.invalidate_token(&ctx, "token_v1").await;
        let still_v2 = mgr
            .get_or_exchange_token(&client, &ctx, &metrics)
            .await
            .unwrap();
        assert_eq!(still_v2, "token_v2");
        assert_eq!(seq.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn slow_exchange_for_tenant_b_does_not_block_tenant_a_and_coalesces_duplicate_misses() {
        let b_calls = Arc::new(AtomicUsize::new(0));
        struct SlowTenantB(Arc<AtomicUsize>);
        impl Respond for SlowTenantB {
            fn respond(&self, _req: &WiremockRequest) -> ResponseTemplate {
                self.0.fetch_add(1, Ordering::SeqCst);
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_millis(350))
                    .set_body_json(serde_json::json!({
                        "access_token": "tok-tenant-b",
                        "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                        "token_type": "DPoP",
                        "expires_in": 300
                    }))
            }
        }

        let sts = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/token"))
            .and(body_string_contains("tenant=tenant-b"))
            .respond_with(SlowTenantB(b_calls.clone()))
            .mount(&sts)
            .await;

        Mock::given(method("POST"))
            .and(path("/oauth/token"))
            .and(body_string_contains("tenant=tenant-a"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "tok-tenant-a",
                "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                "token_type": "DPoP",
                "expires_in": 300
            })))
            .expect(1)
            .mount(&sts)
            .await;

        Mock::given(method("POST"))
            .and(path("/oauth/token"))
            .and(body_string_contains("tenant=tenant-c"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "tok-tenant-c",
                "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                "token_type": "DPoP",
                "expires_in": 300
            })))
            .expect(1)
            .mount(&sts)
            .await;

        let mgr = Arc::new(
            DpopTokenManager::new(sample_config(format!("{}/oauth/token", sts.uri()))).unwrap(),
        );
        let client = crate::http_client::build_http_client().unwrap();
        let (metrics, _reg) = Metrics::new().unwrap();
        let metrics = Arc::new(metrics);

        let ctx_a =
            ContextStore::new(HashMap::from([("tenant".into(), "tenant-a".into())])).resolve();
        let ctx_b =
            ContextStore::new(HashMap::from([("tenant".into(), "tenant-b".into())])).resolve();
        let ctx_c =
            ContextStore::new(HashMap::from([("tenant".into(), "tenant-c".into())])).resolve();

        // Warm Tenant A cache first.
        assert_eq!(
            mgr.get_or_exchange_token(&client, &ctx_a, &metrics)
                .await
                .unwrap(),
            "tok-tenant-a"
        );

        // Launch two concurrent misses for slow Tenant B (~350ms).
        let (mgr_b1, client_b1, ctx_b1, m_b1) =
            (mgr.clone(), client.clone(), ctx_b.clone(), metrics.clone());
        let b1 = tokio::spawn(async move {
            mgr_b1
                .get_or_exchange_token(&client_b1, &ctx_b1, &m_b1)
                .await
        });
        let (mgr_b2, client_b2, ctx_b2, m_b2) =
            (mgr.clone(), client.clone(), ctx_b.clone(), metrics.clone());
        let b2 = tokio::spawn(async move {
            mgr_b2
                .get_or_exchange_token(&client_b2, &ctx_b2, &m_b2)
                .await
        });

        // Give Tenant B's exchange a moment to enter the slow HTTP call.
        tokio::time::sleep(Duration::from_millis(40)).await;

        // While Tenant B is still in flight, Tenant A cached read and Tenant C cold exchange
        // must both complete well under Tenant B's remaining ~310ms delay!
        let start_fast = Instant::now();
        let tok_a = mgr
            .get_or_exchange_token(&client, &ctx_a, &metrics)
            .await
            .unwrap();
        let tok_c = mgr
            .get_or_exchange_token(&client, &ctx_c, &metrics)
            .await
            .unwrap();
        assert_eq!(tok_a, "tok-tenant-a");
        assert_eq!(tok_c, "tok-tenant-c");
        assert!(
            start_fast.elapsed() < Duration::from_millis(200),
            "Tenant A/C blocked behind Tenant B: {:?}",
            start_fast.elapsed()
        );

        // Both Tenant B tasks succeed and coalesced into a single HTTP exchange.
        assert_eq!(b1.await.unwrap().unwrap(), "tok-tenant-b");
        assert_eq!(b2.await.unwrap().unwrap(), "tok-tenant-b");
        assert_eq!(b_calls.load(Ordering::SeqCst), 1);
        assert!(mgr.inflight.lock().is_empty());
    }

    #[tokio::test]
    async fn rejects_oversized_non_dpop_or_non_ascii_graphic_access_tokens() {
        let sts = MockServer::start().await;
        let huge = "x".repeat(MAX_TOKEN_RESPONSE_BYTES + 1024);
        Mock::given(method("POST"))
            .and(path("/huge"))
            .respond_with(ResponseTemplate::new(200).set_body_string(huge))
            .mount(&sts)
            .await;
        Mock::given(method("POST"))
            .and(path("/bearer"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "at-bearer",
                "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                "token_type": "Bearer",
                "expires_in": 300
            })))
            .mount(&sts)
            .await;

        for (subpath, bad_tok) in [
            ("/space", "tok with space"),
            ("/newline", "tok\ninjected"),
            ("/tab", "tok\twith\ttab"),
            ("/nonascii", "tok-é-utf8"),
            ("/empty", ""),
        ] {
            Mock::given(method("POST"))
                .and(path(subpath))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "access_token": bad_tok,
                    "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                    "token_type": "DPoP",
                    "expires_in": 300
                })))
                .mount(&sts)
                .await;
        }

        let client = crate::http_client::build_http_client().unwrap();
        let (metrics, _reg) = Metrics::new().unwrap();
        let ctx = ContextStore::new(HashMap::new()).resolve();

        let mgr_huge = DpopTokenManager::new(sample_config(format!("{}/huge", sts.uri()))).unwrap();
        let err_huge = mgr_huge
            .get_or_exchange_token(&client, &ctx, &metrics)
            .await
            .unwrap_err();
        assert!(err_huge.to_string().contains("byte limit"));

        let mgr_bearer =
            DpopTokenManager::new(sample_config(format!("{}/bearer", sts.uri()))).unwrap();
        let err_bearer = mgr_bearer
            .get_or_exchange_token(&client, &ctx, &metrics)
            .await
            .unwrap_err();
        assert!(err_bearer
            .to_string()
            .contains("expected token_type 'DPoP'"));

        for subpath in ["/space", "/newline", "/tab", "/nonascii", "/empty"] {
            let mgr_bad =
                DpopTokenManager::new(sample_config(format!("{}{subpath}", sts.uri()))).unwrap();
            let err_bad = mgr_bad
                .get_or_exchange_token(&client, &ctx, &metrics)
                .await
                .unwrap_err();
            assert!(
                err_bad.to_string().contains("non-ASCII-graphic"),
                "unexpected error for {subpath}: {err_bad}"
            );
            assert!(mgr_bad.cache.lock().entries.is_empty());
        }
    }
}
