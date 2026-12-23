//! OIDC / OAuth 2.0 JWS (`ES256`, `RS256`) & JWKS token verification primitives.

use std::collections::HashSet;
use std::time::Duration;

use aws_lc_rs::signature::{ParsedPublicKey, RsaPublicKeyComponents, RSA_PKCS1_2048_8192_SHA256};
use chrono::Utc;
use parking_lot::RwLock;
use serde_json::{Map, Value};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::Instant;
use url::Url;

use crate::dpop::{
    decode_b64url_strict_raw, parse_ec_p256_public_key_coords, FORBIDDEN_PRIVATE_JWK_FIELDS,
};
use crate::error::IdentityError;

const MAX_JWT_LEN: usize = 16_384;
const MAX_JWKS_BODY_BYTES: usize = 256 * 1024;
const ECDSA_P256_FIXED_SIG_LEN: usize = 64;
const MIN_RSA_MODULUS_BITS: usize = 2048;
const MAX_RSA_MODULUS_BITS: usize = 8192;
const MIN_RSA_SIG_BYTES: usize = 256;
const MAX_RSA_SIG_BYTES: usize = 1024;

const DEFAULT_LEEWAY_SECS: i64 = 60;
const DEFAULT_CACHE_TTL_SECS: u64 = 300;
const DEFAULT_MIN_REFRESH_SECS: u64 = 60;
const DEFAULT_HTTP_TIMEOUT_SECS: u64 = 10;

/// Supported asymmetric JWS algorithms for OIDC / OAuth 2.0 token verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JwsAlg {
    /// ECDSA using P-256 and SHA-256.
    Es256,
    /// RSASSA-PKCS1-v1_5 using SHA-256 (`2048..=8192`-bit modulus).
    Rs256,
}

impl JwsAlg {
    fn parse_header_alg(alg: &str) -> Result<Self, IdentityError> {
        if alg.eq_ignore_ascii_case("none") {
            return Err(IdentityError::InvalidToken(
                "unsecured JWS 'alg: none' is forbidden".into(),
            ));
        }
        match alg {
            "ES256" => Ok(Self::Es256),
            "RS256" => Ok(Self::Rs256),
            other => Err(IdentityError::InvalidToken(format!(
                "unsupported JWS 'alg': '{other}'"
            ))),
        }
    }
}

/// Verified identity and authorization claims extracted from a cryptographically valid JWT.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedToken {
    /// Subject principal (`sub`).
    pub sub: String,
    /// Optional Synapse multi-tenant scope (`tenant` claim).
    pub tenant: Option<String>,
    /// Optional acting workload / agent principal (`act.sub` per RFC 8693).
    pub agent_id: Option<String>,
    /// Authorized OAuth 2.0 scopes (`scope` space-delimited string and/or `scp` string array).
    pub scopes: Vec<String>,
    /// Optional RFC 9449 sender-constrained DPoP key thumbprint (`cnf.jkt`).
    pub cnf_jkt: Option<String>,
    /// Verified token issuer (`iss`).
    pub iss: String,
    /// Expiration Unix timestamp (`exp`).
    pub exp: i64,
}

/// Configuration for [`JwksVerifier`].
#[derive(Debug, Clone)]
pub struct JwksVerifierConfig {
    /// Static / in-process JWKS document (e.g. from [`crate::sts::StsSigner::jwks_json`]).
    pub local_jwks: Option<Value>,
    /// Optional remote OIDC / OAuth JWKS endpoint URL (`http` or `https`).
    pub remote_jwks_url: Option<String>,
    /// Optional custom HTTP client used to fetch `remote_jwks_url`.
    pub http_client: Option<reqwest::Client>,
    /// Non-empty allowlist of accepted `iss` values (fail-closed if empty).
    pub allowed_issuers: Vec<String>,
    /// Optional required audience (`aud` string or element of `aud` array).
    pub required_audience: Option<String>,
    /// Audience *prefixes* this verifier refuses outright — checked
    /// unconditionally, even when `required_audience` is `None`, and even
    /// when `aud` is absent entirely (nothing to match, so nothing is
    /// rejected by this check alone). Exists for a token minted for one
    /// narrow, non-general purpose whose `aud` varies per issuance (e.g.
    /// Synapse's own push-notification delivery JWTs, whose audience is the
    /// receiving webhook's own origin) and so can't be excluded by a single
    /// `required_audience` value: such a token must never be accepted at a
    /// verifier meant for this gateway's own general-purpose protected
    /// surface, regardless of whether that surface otherwise requires any
    /// audience at all. Empty by default — purely additive, so a verifier
    /// that never sets this behaves exactly as before.
    pub rejected_audience_prefixes: Vec<String>,
    /// Clock-skew leeway in seconds applied to `exp` and `nbf` (default `60`).
    pub leeway_secs: i64,
    /// Normal in-memory TTL for remote JWKS responses (default `300s`).
    pub cache_ttl: Duration,
    /// Minimum interval between remote JWKS refresh attempts on `kid` misses (default `60s`).
    pub min_refresh_interval: Duration,
}

impl Default for JwksVerifierConfig {
    fn default() -> Self {
        Self {
            local_jwks: None,
            remote_jwks_url: None,
            http_client: None,
            allowed_issuers: Vec::new(),
            required_audience: None,
            rejected_audience_prefixes: Vec::new(),
            leeway_secs: DEFAULT_LEEWAY_SECS,
            cache_ttl: Duration::from_secs(DEFAULT_CACHE_TTL_SECS),
            min_refresh_interval: Duration::from_secs(DEFAULT_MIN_REFRESH_SECS),
        }
    }
}

#[derive(Debug, Clone)]
struct ParsedJwk {
    alg: JwsAlg,
    kid: Option<String>,
    public_key: ParsedPublicKey,
}

#[derive(Debug, Default)]
struct RemoteJwksState {
    keys: Vec<ParsedJwk>,
    fetched_at: Option<Instant>,
    last_attempt: Option<Instant>,
}

/// Local + remote-cached JWKS signature and claim verifier for `ES256` and `RS256` JWTs.
#[derive(Debug)]
pub struct JwksVerifier {
    local_keys: Vec<ParsedJwk>,
    remote_jwks_url: Option<String>,
    http_client: reqwest::Client,
    remote_state: RwLock<RemoteJwksState>,
    refresh_gate: AsyncMutex<()>,
    allowed_issuers: Vec<String>,
    required_audience: Option<String>,
    rejected_audience_prefixes: Vec<String>,
    leeway_secs: i64,
    cache_ttl: Duration,
    min_refresh_interval: Duration,
}

/// `true` if `aud_val` (a JWT `aud` claim — a string, or an array of
/// strings) contains any string whose value starts with one of `prefixes`.
/// Tolerant of a malformed `aud` shape (anything but a string or array of
/// strings, or a non-string array element): since this is a rejection
/// check applied unconditionally regardless of `required_audience`, it must
/// never itself become a new way for an otherwise-harmless, already-
/// accepted token shape to start failing — it can only ever make a token
/// *more* likely to be refused when something here actually matches, never
/// error out on a shape this verifier didn't previously care about.
fn aud_claim_matches_any_prefix(aud_val: &Value, prefixes: &[String]) -> bool {
    match aud_val {
        Value::String(s) => prefixes.iter().any(|p| s.starts_with(p.as_str())),
        Value::Array(arr) => arr.iter().any(|item| {
            item.as_str()
                .is_some_and(|s| prefixes.iter().any(|p| s.starts_with(p.as_str())))
        }),
        _ => false,
    }
}

impl JwksVerifier {
    /// Construct a [`JwksVerifier`] from `config`, failing closed if `allowed_issuers` is empty,
    /// neither local nor remote JWKS is configured, or `local_jwks` contains invalid/weak keys.
    pub fn new(config: JwksVerifierConfig) -> Result<Self, IdentityError> {
        if config.allowed_issuers.is_empty()
            || config
                .allowed_issuers
                .iter()
                .any(|iss| iss.trim().is_empty())
        {
            return Err(IdentityError::InvalidToken(
                "JwksVerifier allowed_issuers must be non-empty and contain no blank issuers"
                    .into(),
            ));
        }

        if let Some(ref aud) = config.required_audience {
            if aud.trim().is_empty() {
                return Err(IdentityError::InvalidToken(
                    "JwksVerifier required_audience must not be blank".into(),
                ));
            }
        }

        if config.local_jwks.is_none() && config.remote_jwks_url.is_none() {
            return Err(IdentityError::InvalidToken(
                "JwksVerifier requires at least one of local_jwks or remote_jwks_url".into(),
            ));
        }

        if let Some(ref raw_url) = config.remote_jwks_url {
            validate_jwks_url(raw_url)?;
        }

        let local_keys = match config.local_jwks {
            Some(ref jwks) => parse_jwks_document(jwks)?,
            None => Vec::new(),
        };

        if local_keys.is_empty() && config.remote_jwks_url.is_none() {
            return Err(IdentityError::InvalidToken(
                "local_jwks contains no usable verification keys and remote_jwks_url is unset"
                    .into(),
            ));
        }

        let http_client = match config.http_client {
            Some(client) => client,
            None => reqwest::Client::builder()
                .timeout(Duration::from_secs(DEFAULT_HTTP_TIMEOUT_SECS))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|e| {
                    IdentityError::InvalidToken(format!("failed to build JWKS HTTP client: {e}"))
                })?,
        };

        Ok(Self {
            local_keys,
            remote_jwks_url: config.remote_jwks_url,
            http_client,
            remote_state: RwLock::new(RemoteJwksState::default()),
            refresh_gate: AsyncMutex::new(()),
            allowed_issuers: config.allowed_issuers,
            required_audience: config.required_audience,
            rejected_audience_prefixes: config.rejected_audience_prefixes,
            leeway_secs: config.leeway_secs.max(0),
            cache_ttl: config.cache_ttl,
            min_refresh_interval: config.min_refresh_interval,
        })
    }

    /// Verify a compact JWS access/ID token against the current wall-clock Unix timestamp.
    pub async fn verify(&self, token: &str) -> Result<VerifiedToken, IdentityError> {
        let now = Utc::now().timestamp();
        self.verify_at(token, now).await
    }

    /// Verify a compact JWS access/ID token at an explicit Unix timestamp (`now_unix_secs`).
    pub async fn verify_at(
        &self,
        token: &str,
        now_unix_secs: i64,
    ) -> Result<VerifiedToken, IdentityError> {
        // 1. Cap token size and split into exact 3 compact JWS segments.
        if token.is_empty() || token.len() > MAX_JWT_LEN {
            return Err(IdentityError::InvalidToken(format!(
                "JWT length must be 1..={MAX_JWT_LEN} bytes"
            )));
        }

        let mut segments = token.split('.');
        let (Some(header_b64), Some(payload_b64), Some(sig_b64), None) = (
            segments.next(),
            segments.next(),
            segments.next(),
            segments.next(),
        ) else {
            return Err(IdentityError::InvalidToken(
                "JWT must contain exactly 3 dot-separated segments".into(),
            ));
        };

        let header_bytes = decode_b64url_strict(header_b64, "JWT header")?;
        let payload_bytes = decode_b64url_strict(payload_b64, "JWT payload")?;
        let sig_bytes = decode_b64url_strict(sig_b64, "JWT signature")?;

        let header_val: Value = serde_json::from_slice(&header_bytes)
            .map_err(|e| IdentityError::InvalidToken(format!("invalid JWT header JSON: {e}")))?;
        let header_obj = header_val.as_object().ok_or_else(|| {
            IdentityError::InvalidToken("JWT header must be a JSON object".into())
        })?;

        let payload_val: Value = serde_json::from_slice(&payload_bytes)
            .map_err(|e| IdentityError::InvalidToken(format!("invalid JWT payload JSON: {e}")))?;
        let payload_obj = payload_val.as_object().ok_or_else(|| {
            IdentityError::InvalidToken("JWT payload must be a JSON object".into())
        })?;

        // 2. Validate JOSE header parameters before any key lookup or remote JWKS fetch.
        if header_obj.contains_key("crit") {
            return Err(IdentityError::InvalidToken(
                "unsupported critical header parameter 'crit' in JWT".into(),
            ));
        }

        if let Some(typ_val) = header_obj.get("typ") {
            let typ = typ_val.as_str().ok_or_else(|| {
                IdentityError::InvalidToken("JWT header 'typ' must be a string".into())
            })?;
            if typ.eq_ignore_ascii_case("dpop+jwt")
                || typ.eq_ignore_ascii_case("application/dpop+jwt")
            {
                return Err(IdentityError::InvalidToken(
                    "cross-JWT confusion: 'dpop+jwt' proof cannot be verified as an access token"
                        .into(),
                ));
            }
            let accepted_typ = typ.eq_ignore_ascii_case("jwt")
                || typ.eq_ignore_ascii_case("application/jwt")
                || typ.eq_ignore_ascii_case("at+jwt")
                || typ.eq_ignore_ascii_case("application/at+jwt");
            if !accepted_typ {
                return Err(IdentityError::InvalidToken(format!(
                    "unsupported JWT header 'typ': '{typ}'"
                )));
            }
        }

        let alg_str = header_obj
            .get("alg")
            .and_then(Value::as_str)
            .ok_or_else(|| IdentityError::InvalidToken("JWT header missing string 'alg'".into()))?;
        let alg = JwsAlg::parse_header_alg(alg_str)?;

        match alg {
            JwsAlg::Es256 => {
                if sig_bytes.len() != ECDSA_P256_FIXED_SIG_LEN {
                    return Err(IdentityError::InvalidToken(format!(
                        "ES256 signature must be {ECDSA_P256_FIXED_SIG_LEN} bytes, got {}",
                        sig_bytes.len()
                    )));
                }
            }
            JwsAlg::Rs256 => {
                if !(MIN_RSA_SIG_BYTES..=MAX_RSA_SIG_BYTES).contains(&sig_bytes.len()) {
                    return Err(IdentityError::InvalidToken(format!(
                        "RS256 signature length {} outside {MIN_RSA_SIG_BYTES}..={MAX_RSA_SIG_BYTES} bytes",
                        sig_bytes.len()
                    )));
                }
            }
        }

        let header_kid = match header_obj.get("kid") {
            Some(v) => {
                let kid = v.as_str().ok_or_else(|| {
                    IdentityError::InvalidToken("JWT header 'kid' must be a string".into())
                })?;
                if kid.is_empty() {
                    return Err(IdentityError::InvalidToken(
                        "JWT header 'kid' must not be empty".into(),
                    ));
                }
                Some(kid)
            }
            None => None,
        };

        // 3. Resolve verification key from local JWKS or cached/refreshed remote JWKS.
        let public_key = self.resolve_signing_key(alg, header_kid).await?;

        // 4. Verify cryptographic signature BEFORE trusting any claim in `payload_obj`.
        let signing_input_len = header_b64.len() + 1 + payload_b64.len();
        let signing_input = &token.as_bytes()[..signing_input_len];
        public_key
            .verify_sig(signing_input, &sig_bytes)
            .map_err(|_| IdentityError::InvalidToken("JWT signature verification failed".into()))?;

        // 5. Validate claims (`iss`, `sub`, `exp`, `nbf`, `aud`, `tenant`, `act`, `cnf`, `scope`/`scp`).
        self.validate_claims(payload_obj, now_unix_secs)
    }

    async fn resolve_signing_key(
        &self,
        alg: JwsAlg,
        header_kid: Option<&str>,
    ) -> Result<ParsedPublicKey, IdentityError> {
        // Local keys have priority when `kid` is explicitly specified or no remote JWKS exists.
        if let Some(kid) = header_kid {
            if let Some(found) = find_key_by_kid(&self.local_keys, alg, kid) {
                return Ok(found);
            }
        } else if self.remote_jwks_url.is_none() {
            return find_single_key_for_alg(&self.local_keys, &[], alg);
        }

        let Some(ref remote_url) = self.remote_jwks_url else {
            return Err(IdentityError::InvalidToken(
                "no matching signing key found in local JWKS".into(),
            ));
        };

        // Fast path: check in-memory remote cache under sync read lock (never held across `.await`).
        match self.lookup_remote_cache(alg, header_kid) {
            RemoteCacheDecision::Hit(key) => return Ok(key),
            RemoteCacheDecision::RateLimited(err) => return Err(err),
            RemoteCacheDecision::NeedsRefresh => {}
        }

        // Slow path: serialize concurrent cache misses / refreshes via async mutex.
        let _refresh_guard = self.refresh_gate.lock().await;

        // Re-check state in case an earlier holder of `refresh_gate` already refreshed.
        match self.lookup_remote_cache(alg, header_kid) {
            RemoteCacheDecision::Hit(key) => return Ok(key),
            RemoteCacheDecision::RateLimited(err) => return Err(err),
            RemoteCacheDecision::NeedsRefresh => {}
        }

        match self.fetch_remote_jwks(remote_url).await {
            Ok(fetched_keys) => {
                let completed_at = Instant::now();
                let mut state = self.remote_state.write();
                state.keys = fetched_keys;
                state.fetched_at = Some(completed_at);
                state.last_attempt = Some(completed_at);
                match_in_local_and_remote(&self.local_keys, &state.keys, alg, header_kid)
            }
            Err(err) => {
                let mut state = self.remote_state.write();
                state.last_attempt = Some(Instant::now());
                // Graceful stale-key fallback when a TTL-triggered refresh encounters a transient IdP error.
                if state.fetched_at.is_some() {
                    if let Ok(key) =
                        match_in_local_and_remote(&self.local_keys, &state.keys, alg, header_kid)
                    {
                        return Ok(key);
                    }
                }
                Err(err)
            }
        }
    }

    fn lookup_remote_cache(&self, alg: JwsAlg, header_kid: Option<&str>) -> RemoteCacheDecision {
        let now = Instant::now();
        let state = self.remote_state.read();
        let is_fresh = state
            .fetched_at
            .is_some_and(|t| now.duration_since(t) < self.cache_ttl);

        if is_fresh {
            if let Ok(key) =
                match_in_local_and_remote(&self.local_keys, &state.keys, alg, header_kid)
            {
                return RemoteCacheDecision::Hit(key);
            }

            if state
                .last_attempt
                .is_some_and(|t| now.duration_since(t) < self.min_refresh_interval)
            {
                return RemoteCacheDecision::RateLimited(IdentityError::InvalidToken(
                    "no matching signing key found in JWKS (refresh rate-limited)".into(),
                ));
            }
        } else if state
            .last_attempt
            .is_some_and(|t| now.duration_since(t) < self.min_refresh_interval)
        {
            if state.fetched_at.is_some() {
                if let Ok(key) =
                    match_in_local_and_remote(&self.local_keys, &state.keys, alg, header_kid)
                {
                    return RemoteCacheDecision::Hit(key);
                }
            }
            return RemoteCacheDecision::RateLimited(IdentityError::InvalidToken(
                "remote JWKS refresh rate-limited after recent attempt".into(),
            ));
        }

        RemoteCacheDecision::NeedsRefresh
    }

    async fn fetch_remote_jwks(&self, url: &str) -> Result<Vec<ParsedJwk>, IdentityError> {
        let mut resp = self
            .http_client
            .get(url)
            .header(reqwest::header::ACCEPT, "application/json")
            .send()
            .await
            .map_err(|e| {
                IdentityError::InvalidToken(format!("failed to fetch remote JWKS '{url}': {e}"))
            })?;

        if !resp.status().is_success() {
            return Err(IdentityError::InvalidToken(format!(
                "remote JWKS endpoint '{url}' returned HTTP {}",
                resp.status()
            )));
        }

        if let Some(len) = resp.content_length() {
            if len > MAX_JWKS_BODY_BYTES as u64 {
                return Err(IdentityError::InvalidToken(format!(
                    "remote JWKS response Content-Length ({len}) exceeds {MAX_JWKS_BODY_BYTES} bytes"
                )));
            }
        }

        let mut body = Vec::new();
        while let Some(chunk) = resp.chunk().await.map_err(|e| {
            IdentityError::InvalidToken(format!("failed reading remote JWKS response body: {e}"))
        })? {
            if body.len().saturating_add(chunk.len()) > MAX_JWKS_BODY_BYTES {
                return Err(IdentityError::InvalidToken(format!(
                    "remote JWKS response body exceeds {MAX_JWKS_BODY_BYTES} bytes"
                )));
            }
            body.extend_from_slice(&chunk);
        }

        let jwks_val: Value = serde_json::from_slice(&body)
            .map_err(|e| IdentityError::InvalidToken(format!("invalid remote JWKS JSON: {e}")))?;

        parse_jwks_document(&jwks_val)
    }

    fn validate_claims(
        &self,
        claims: &Map<String, Value>,
        now_unix_secs: i64,
    ) -> Result<VerifiedToken, IdentityError> {
        if self.allowed_issuers.is_empty() {
            return Err(IdentityError::InvalidToken(
                "JwksVerifier allowed_issuers is empty".into(),
            ));
        }

        let iss = claims
            .get("iss")
            .and_then(Value::as_str)
            .ok_or_else(|| IdentityError::InvalidToken("JWT missing string 'iss' claim".into()))?;
        if iss.trim().is_empty() || !self.allowed_issuers.iter().any(|allowed| allowed == iss) {
            return Err(IdentityError::InvalidToken(format!(
                "untrusted JWT issuer '{iss}'"
            )));
        }

        let sub = claims
            .get("sub")
            .and_then(Value::as_str)
            .ok_or_else(|| IdentityError::InvalidToken("JWT missing string 'sub' claim".into()))?;
        if sub.trim().is_empty() {
            return Err(IdentityError::InvalidToken(
                "JWT 'sub' claim must not be empty".into(),
            ));
        }

        let exp = claims
            .get("exp")
            .and_then(Value::as_i64)
            .ok_or_else(|| IdentityError::InvalidToken("JWT missing integer 'exp' claim".into()))?;
        if now_unix_secs > exp.saturating_add(self.leeway_secs) {
            return Err(IdentityError::InvalidToken(format!(
                "JWT expired at {exp} (now {now_unix_secs}, leeway {}s)",
                self.leeway_secs
            )));
        }

        if let Some(nbf_val) = claims.get("nbf") {
            let nbf = nbf_val.as_i64().ok_or_else(|| {
                IdentityError::InvalidToken("JWT 'nbf' claim must be an integer".into())
            })?;
            if now_unix_secs < nbf.saturating_sub(self.leeway_secs) {
                return Err(IdentityError::InvalidToken(format!(
                    "JWT not valid before {nbf} (now {now_unix_secs}, leeway {}s)",
                    self.leeway_secs
                )));
            }
        }

        if !self.rejected_audience_prefixes.is_empty() {
            if let Some(aud_val) = claims.get("aud") {
                if aud_claim_matches_any_prefix(aud_val, &self.rejected_audience_prefixes) {
                    return Err(IdentityError::InvalidToken(
                        "JWT 'aud' claim matches a reserved audience this verifier refuses".into(),
                    ));
                }
            }
        }

        if let Some(ref req_aud) = self.required_audience {
            let aud_val = claims.get("aud").ok_or_else(|| {
                IdentityError::InvalidToken(format!(
                    "JWT missing required 'aud' claim (expected '{req_aud}')"
                ))
            })?;
            let matched = match aud_val {
                Value::String(s) => s == req_aud,
                Value::Array(arr) => {
                    let mut found = false;
                    for item in arr {
                        let s = item.as_str().ok_or_else(|| {
                            IdentityError::InvalidToken(
                                "JWT 'aud' array elements must all be strings".into(),
                            )
                        })?;
                        if s == req_aud {
                            found = true;
                        }
                    }
                    found
                }
                _ => {
                    return Err(IdentityError::InvalidToken(
                        "JWT 'aud' claim must be a string or array of strings".into(),
                    ));
                }
            };
            if !matched {
                return Err(IdentityError::InvalidToken(format!(
                    "JWT 'aud' claim does not contain required audience '{req_aud}'"
                )));
            }
        }

        let tenant = match claims.get("tenant") {
            Some(val) => {
                let s = val.as_str().ok_or_else(|| {
                    IdentityError::InvalidToken("JWT 'tenant' claim must be a string".into())
                })?;
                if s.trim().is_empty() {
                    return Err(IdentityError::InvalidToken(
                        "JWT 'tenant' claim must not be empty".into(),
                    ));
                }
                Some(s.to_owned())
            }
            None => None,
        };

        let agent_id = match claims.get("act") {
            Some(act_val) => {
                let act_obj = act_val.as_object().ok_or_else(|| {
                    IdentityError::InvalidToken("JWT 'act' claim must be a JSON object".into())
                })?;
                let act_sub = act_obj.get("sub").and_then(Value::as_str).ok_or_else(|| {
                    IdentityError::InvalidToken("JWT 'act' claim missing string 'sub'".into())
                })?;
                if act_sub.trim().is_empty() {
                    return Err(IdentityError::InvalidToken(
                        "JWT 'act.sub' claim must not be empty".into(),
                    ));
                }
                Some(act_sub.to_owned())
            }
            None => None,
        };

        let cnf_jkt = match claims.get("cnf") {
            Some(cnf_val) => {
                let cnf_obj = cnf_val.as_object().ok_or_else(|| {
                    IdentityError::InvalidToken("JWT 'cnf' claim must be a JSON object".into())
                })?;
                match cnf_obj.get("jkt") {
                    Some(jkt_val) => {
                        let jkt = jkt_val.as_str().ok_or_else(|| {
                            IdentityError::InvalidToken(
                                "JWT 'cnf.jkt' claim must be a string".into(),
                            )
                        })?;
                        if jkt.trim().is_empty() {
                            return Err(IdentityError::InvalidToken(
                                "JWT 'cnf.jkt' claim must not be empty".into(),
                            ));
                        }
                        Some(jkt.to_owned())
                    }
                    None => None,
                }
            }
            None => None,
        };

        let scopes = extract_scopes(claims)?;

        Ok(VerifiedToken {
            sub: sub.to_owned(),
            tenant,
            agent_id,
            scopes,
            cnf_jkt,
            iss: iss.to_owned(),
            exp,
        })
    }
}

fn extract_scopes(claims: &Map<String, Value>) -> Result<Vec<String>, IdentityError> {
    let mut scopes = Vec::new();
    let mut seen = HashSet::new();

    if let Some(scope_val) = claims.get("scope") {
        let scope_str = scope_val.as_str().ok_or_else(|| {
            IdentityError::InvalidToken("JWT 'scope' claim must be a string".into())
        })?;
        for token in scope_str.split_whitespace() {
            if seen.insert(token.to_owned()) {
                scopes.push(token.to_owned());
            }
        }
    }

    if let Some(scp_val) = claims.get("scp") {
        let scp_arr = scp_val.as_array().ok_or_else(|| {
            IdentityError::InvalidToken("JWT 'scp' claim must be an array of strings".into())
        })?;
        for item in scp_arr {
            let s = item.as_str().ok_or_else(|| {
                IdentityError::InvalidToken("JWT 'scp' array elements must be strings".into())
            })?;
            let trimmed = s.trim();
            if !trimmed.is_empty() && seen.insert(trimmed.to_owned()) {
                scopes.push(trimmed.to_owned());
            }
        }
    }

    Ok(scopes)
}

fn find_key_by_kid(keys: &[ParsedJwk], alg: JwsAlg, kid: &str) -> Option<ParsedPublicKey> {
    keys.iter()
        .find(|k| k.alg == alg && k.kid.as_deref() == Some(kid))
        .map(|k| k.public_key.clone())
}

fn find_single_key_for_alg(
    local_keys: &[ParsedJwk],
    remote_keys: &[ParsedJwk],
    alg: JwsAlg,
) -> Result<ParsedPublicKey, IdentityError> {
    let mut matches = local_keys
        .iter()
        .chain(remote_keys.iter())
        .filter(|k| k.alg == alg);

    let Some(first) = matches.next() else {
        return Err(IdentityError::InvalidToken(
            "no matching signing key found in JWKS".into(),
        ));
    };

    if matches.next().is_some() {
        return Err(IdentityError::InvalidToken(
            "JWT omits 'kid' but JWKS contains multiple keys for algorithm".into(),
        ));
    }

    Ok(first.public_key.clone())
}

fn match_in_local_and_remote(
    local_keys: &[ParsedJwk],
    remote_keys: &[ParsedJwk],
    alg: JwsAlg,
    header_kid: Option<&str>,
) -> Result<ParsedPublicKey, IdentityError> {
    match header_kid {
        Some(kid) => find_key_by_kid(local_keys, alg, kid)
            .or_else(|| find_key_by_kid(remote_keys, alg, kid))
            .ok_or_else(|| {
                IdentityError::InvalidToken(format!(
                    "no signing key with kid '{kid}' for {alg:?} found in JWKS"
                ))
            }),
        None => find_single_key_for_alg(local_keys, remote_keys, alg),
    }
}

fn validate_jwks_url(raw_url: &str) -> Result<(), IdentityError> {
    let parsed = Url::parse(raw_url)
        .map_err(|e| IdentityError::InvalidToken(format!("invalid remote JWKS URL: {e}")))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(IdentityError::InvalidToken(format!(
            "remote JWKS URL must use 'http' or 'https', got '{}'",
            parsed.scheme()
        )));
    }
    if parsed.host_str().is_none_or(str::is_empty) {
        return Err(IdentityError::InvalidToken(
            "remote JWKS URL must include a host".into(),
        ));
    }
    Ok(())
}

enum RemoteCacheDecision {
    Hit(ParsedPublicKey),
    RateLimited(IdentityError),
    NeedsRefresh,
}

fn parse_jwks_document(jwks: &Value) -> Result<Vec<ParsedJwk>, IdentityError> {
    let obj = jwks
        .as_object()
        .ok_or_else(|| IdentityError::InvalidToken("JWKS document must be a JSON object".into()))?;
    let keys_arr = obj
        .get("keys")
        .and_then(Value::as_array)
        .ok_or_else(|| IdentityError::InvalidToken("JWKS document missing 'keys' array".into()))?;

    let mut parsed_keys = Vec::with_capacity(keys_arr.len());
    let mut seen_kids: HashSet<(JwsAlg, String)> = HashSet::new();

    for jwk_val in keys_arr {
        if let Some(parsed) = parse_single_jwk(jwk_val)? {
            if let Some(ref kid) = parsed.kid {
                if !seen_kids.insert((parsed.alg, kid.clone())) {
                    return Err(IdentityError::InvalidToken(format!(
                        "duplicate JWK kid '{kid}' for {:?}",
                        parsed.alg
                    )));
                }
            }
            parsed_keys.push(parsed);
        }
    }

    if parsed_keys.is_empty() {
        return Err(IdentityError::InvalidToken(
            "JWKS document contains no usable ES256 or RS256 signature verification keys".into(),
        ));
    }

    Ok(parsed_keys)
}

fn parse_single_jwk(jwk: &Value) -> Result<Option<ParsedJwk>, IdentityError> {
    let obj = jwk
        .as_object()
        .ok_or_else(|| IdentityError::InvalidToken("JWK entry must be a JSON object".into()))?;

    for &field in FORBIDDEN_PRIVATE_JWK_FIELDS {
        if obj.contains_key(field) {
            return Err(IdentityError::InvalidToken(format!(
                "JWK must not contain private or symmetric key parameter '{field}'"
            )));
        }
    }

    let key_use = match obj.get("use") {
        Some(use_val) => {
            let s = use_val
                .as_str()
                .ok_or_else(|| IdentityError::InvalidToken("JWK 'use' must be a string".into()))?;
            if s.is_empty() {
                return Err(IdentityError::InvalidToken(
                    "JWK 'use' must not be empty".into(),
                ));
            }
            Some(s)
        }
        None => None,
    };

    let kid = match obj.get("kid") {
        Some(kid_val) => {
            let s = kid_val
                .as_str()
                .ok_or_else(|| IdentityError::InvalidToken("JWK 'kid' must be a string".into()))?;
            if s.is_empty() {
                return Err(IdentityError::InvalidToken(
                    "JWK 'kid' must not be empty".into(),
                ));
            }
            Some(s.to_owned())
        }
        None => None,
    };

    let alg_opt = match obj.get("alg") {
        Some(alg_val) => {
            let s = alg_val
                .as_str()
                .ok_or_else(|| IdentityError::InvalidToken("JWK 'alg' must be a string".into()))?;
            if s.is_empty() || s.eq_ignore_ascii_case("none") {
                return Err(IdentityError::InvalidToken(format!(
                    "invalid JWK 'alg': '{s}'"
                )));
            }
            Some(s)
        }
        None => None,
    };

    let kty = obj
        .get("kty")
        .and_then(Value::as_str)
        .ok_or_else(|| IdentityError::InvalidToken("JWK missing string 'kty'".into()))?;

    match kty {
        "EC" => parse_ec_jwk_entry(obj, kid, key_use, alg_opt),
        "RSA" => parse_rsa_jwk_entry(obj, kid, key_use, alg_opt),
        "OKP" => parse_okp_jwk_entry(obj, alg_opt),
        "oct" => Err(IdentityError::InvalidToken(
            "symmetric 'oct' JWK is forbidden".into(),
        )),
        other => Err(IdentityError::InvalidToken(format!(
            "unsupported JWK 'kty': '{other}'"
        ))),
    }
}

fn parse_ec_jwk_entry(
    obj: &Map<String, Value>,
    kid: Option<String>,
    key_use: Option<&str>,
    alg_opt: Option<&str>,
) -> Result<Option<ParsedJwk>, IdentityError> {
    let crv = obj
        .get("crv")
        .and_then(Value::as_str)
        .ok_or_else(|| IdentityError::InvalidToken("EC JWK missing string 'crv'".into()))?;
    if crv.is_empty() {
        return Err(IdentityError::InvalidToken(
            "EC JWK 'crv' must not be empty".into(),
        ));
    }

    let x_b64 = obj
        .get("x")
        .and_then(Value::as_str)
        .ok_or_else(|| IdentityError::InvalidToken("EC JWK missing string 'x'".into()))?;
    let y_b64 = obj
        .get("y")
        .and_then(Value::as_str)
        .ok_or_else(|| IdentityError::InvalidToken("EC JWK missing string 'y'".into()))?;

    // Reject cross-family kty/alg contradictions (e.g. EC key claiming RS256/PS256/EdDSA/HS256).
    if let Some(alg) = alg_opt {
        let valid_ec_alg =
            matches!(alg, "ES256" | "ES384" | "ES512" | "ES256K") || alg.starts_with("ECDH-ES");
        if !valid_ec_alg {
            return Err(IdentityError::InvalidToken(format!(
                "EC JWK has incompatible 'alg': '{alg}'"
            )));
        }
        if key_use == Some("sig") && alg.starts_with("ECDH-ES") {
            return Err(IdentityError::InvalidToken(format!(
                "EC JWK with 'use: sig' has incompatible key-agreement 'alg': '{alg}'"
            )));
        }
    }

    match crv {
        "P-256" => {
            if let Some(alg) = alg_opt {
                if alg != "ES256" && !alg.starts_with("ECDH-ES") {
                    return Err(IdentityError::InvalidToken(format!(
                        "EC P-256 JWK has incompatible 'alg': '{alg}'"
                    )));
                }
            }

            // Always validate P-256 curve point so malformed/off-curve coordinates never slip through.
            let public_key = parse_ec_p256_public_key_coords(x_b64, y_b64)
                .map_err(IdentityError::InvalidToken)?;

            if key_use.is_some_and(|u| u != "sig")
                || alg_opt.is_some_and(|a| a.starts_with("ECDH-ES"))
            {
                return Ok(None);
            }

            Ok(Some(ParsedJwk {
                alg: JwsAlg::Es256,
                kid,
                public_key,
            }))
        }
        "P-384" => {
            if let Some(alg) = alg_opt {
                if alg != "ES384" && !alg.starts_with("ECDH-ES") {
                    return Err(IdentityError::InvalidToken(format!(
                        "EC P-384 JWK has incompatible 'alg': '{alg}'"
                    )));
                }
            }
            decode_b64url_strict(x_b64, "EC JWK 'x'")?;
            decode_b64url_strict(y_b64, "EC JWK 'y'")?;
            Ok(None)
        }
        "P-521" => {
            if let Some(alg) = alg_opt {
                if alg != "ES512" && !alg.starts_with("ECDH-ES") {
                    return Err(IdentityError::InvalidToken(format!(
                        "EC P-521 JWK has incompatible 'alg': '{alg}'"
                    )));
                }
            }
            decode_b64url_strict(x_b64, "EC JWK 'x'")?;
            decode_b64url_strict(y_b64, "EC JWK 'y'")?;
            Ok(None)
        }
        "secp256k1" => {
            if let Some(alg) = alg_opt {
                if alg != "ES256K" {
                    return Err(IdentityError::InvalidToken(format!(
                        "EC secp256k1 JWK has incompatible 'alg': '{alg}'"
                    )));
                }
            }
            decode_b64url_strict(x_b64, "EC JWK 'x'")?;
            decode_b64url_strict(y_b64, "EC JWK 'y'")?;
            Ok(None)
        }
        other => Err(IdentityError::InvalidToken(format!(
            "unsupported EC JWK 'crv': '{other}'"
        ))),
    }
}

fn parse_rsa_jwk_entry(
    obj: &Map<String, Value>,
    kid: Option<String>,
    key_use: Option<&str>,
    alg_opt: Option<&str>,
) -> Result<Option<ParsedJwk>, IdentityError> {
    if let Some(alg) = alg_opt {
        let is_rsa_sig_alg = matches!(
            alg,
            "RS256" | "RS384" | "RS512" | "PS256" | "PS384" | "PS512"
        );
        let is_rsa_enc_alg = matches!(
            alg,
            "RSA-OAEP" | "RSA-OAEP-256" | "RSA-OAEP-384" | "RSA-OAEP-512" | "RSA1_5"
        );
        if !is_rsa_sig_alg && !is_rsa_enc_alg {
            return Err(IdentityError::InvalidToken(format!(
                "RSA JWK has incompatible 'alg': '{alg}'"
            )));
        }
        if key_use == Some("sig") && is_rsa_enc_alg {
            return Err(IdentityError::InvalidToken(format!(
                "RSA JWK with 'use: sig' has incompatible encryption 'alg': '{alg}'"
            )));
        }
    }

    let n_b64 = obj
        .get("n")
        .and_then(Value::as_str)
        .ok_or_else(|| IdentityError::InvalidToken("RSA JWK missing string 'n'".into()))?;
    let e_b64 = obj
        .get("e")
        .and_then(Value::as_str)
        .ok_or_else(|| IdentityError::InvalidToken("RSA JWK missing string 'e'".into()))?;

    let n_bytes = decode_b64url_strict(n_b64, "RSA JWK 'n'")?;
    let e_bytes = decode_b64url_strict(e_b64, "RSA JWK 'e'")?;

    if n_bytes.len() < MIN_RSA_SIG_BYTES || n_bytes[0] == 0 {
        return Err(IdentityError::InvalidToken(
            "RSA JWK modulus 'n' must be >= 2048 bits without leading zero bytes".into(),
        ));
    }

    let modulus_bits = (n_bytes.len() - 1) * 8 + (8 - n_bytes[0].leading_zeros() as usize);
    if !(MIN_RSA_MODULUS_BITS..=MAX_RSA_MODULUS_BITS).contains(&modulus_bits) {
        return Err(IdentityError::InvalidToken(format!(
            "RSA JWK modulus bit length {modulus_bits} outside {MIN_RSA_MODULUS_BITS}..={MAX_RSA_MODULUS_BITS}"
        )));
    }

    if n_bytes.last().is_none_or(|b| b & 1 == 0) {
        return Err(IdentityError::InvalidToken(
            "RSA JWK modulus 'n' must be odd".into(),
        ));
    }

    if e_bytes.is_empty()
        || e_bytes[0] == 0
        || e_bytes.as_slice() == [1]
        || e_bytes.last().is_none_or(|b| b & 1 == 0)
    {
        return Err(IdentityError::InvalidToken(
            "RSA JWK public exponent 'e' must be an odd integer > 1 without leading zero bytes"
                .into(),
        ));
    }

    let components = RsaPublicKeyComponents {
        n: n_bytes.as_slice(),
        e: e_bytes.as_slice(),
    };
    let public_key = components
        .to_parsed_public_key(&RSA_PKCS1_2048_8192_SHA256)
        .map_err(|_| IdentityError::InvalidToken("invalid RSA public key components".into()))?;

    if key_use.is_some_and(|u| u != "sig") {
        return Ok(None);
    }

    match alg_opt {
        None | Some("RS256") => Ok(Some(ParsedJwk {
            alg: JwsAlg::Rs256,
            kid,
            public_key,
        })),
        Some(_) => Ok(None),
    }
}

fn parse_okp_jwk_entry(
    obj: &Map<String, Value>,
    alg_opt: Option<&str>,
) -> Result<Option<ParsedJwk>, IdentityError> {
    let crv = obj
        .get("crv")
        .and_then(Value::as_str)
        .ok_or_else(|| IdentityError::InvalidToken("OKP JWK missing string 'crv'".into()))?;
    if !matches!(crv, "Ed25519" | "Ed448" | "X25519" | "X448") {
        return Err(IdentityError::InvalidToken(format!(
            "unsupported OKP JWK 'crv': '{crv}'"
        )));
    }

    let x_b64 = obj
        .get("x")
        .and_then(Value::as_str)
        .ok_or_else(|| IdentityError::InvalidToken("OKP JWK missing string 'x'".into()))?;
    decode_b64url_strict(x_b64, "OKP JWK 'x'")?;

    if let Some(alg) = alg_opt {
        let valid_okp_alg =
            matches!(alg, "EdDSA" | "Ed25519" | "Ed448") || alg.starts_with("ECDH-ES");
        if !valid_okp_alg {
            return Err(IdentityError::InvalidToken(format!(
                "OKP JWK has incompatible 'alg': '{alg}'"
            )));
        }
    }

    Ok(None)
}

fn decode_b64url_strict(input: &str, field: &str) -> Result<Vec<u8>, IdentityError> {
    decode_b64url_strict_raw(input, field).map_err(IdentityError::InvalidToken)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dpop::DpopSigner;
    use crate::sts::{MintTokenParams, StsSigner};
    use aws_lc_rs::rand::SystemRandom;
    use aws_lc_rs::rsa::{KeyPair as RsaKeyPair, KeySize};
    use aws_lc_rs::signature::{KeyPair as _, RSA_PKCS1_SHA256};
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine as _;
    use serde_json::json;
    use std::sync::Arc;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// Parse DER-encoded RFC 8017 `RSAPublicKey ::= SEQUENCE { modulus INTEGER, publicExponent INTEGER }`
    /// into unsigned big-endian `(n, e)` byte vectors (stripping ASN.1 sign-padding `0x00`).
    fn extract_rsa_ne_from_pkcs1_der(der: &[u8]) -> (Vec<u8>, Vec<u8>) {
        fn read_tlv(input: &[u8], expected_tag: u8) -> (&[u8], &[u8]) {
            assert!(!input.is_empty() && input[0] == expected_tag);
            let (len, hdr_len) = if input[1] & 0x80 == 0 {
                (input[1] as usize, 2)
            } else {
                let num_bytes = (input[1] & 0x7f) as usize;
                let mut l = 0usize;
                for &b in &input[2..2 + num_bytes] {
                    l = (l << 8) | (b as usize);
                }
                (l, 2 + num_bytes)
            };
            (&input[hdr_len..hdr_len + len], &input[hdr_len + len..])
        }

        let (seq_body, rem) = read_tlv(der, 0x30);
        assert!(rem.is_empty());
        let (mut n, rest) = read_tlv(seq_body, 0x02);
        let (mut e, rest2) = read_tlv(rest, 0x02);
        assert!(rest2.is_empty());
        if n.first() == Some(&0) {
            n = &n[1..];
        }
        if e.first() == Some(&0) {
            e = &e[1..];
        }
        (n.to_vec(), e.to_vec())
    }

    fn sign_rs256_jwt(rsa_key: &RsaKeyPair, header: &Value, claims: &Value) -> String {
        let h_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(header).unwrap());
        let p_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).unwrap());
        let signing_input = format!("{h_b64}.{p_b64}");
        let mut sig = vec![0u8; rsa_key.public_modulus_len()];
        rsa_key
            .sign(
                &RSA_PKCS1_SHA256,
                &SystemRandom::new(),
                signing_input.as_bytes(),
                &mut sig,
            )
            .unwrap();
        let s_b64 = URL_SAFE_NO_PAD.encode(&sig);
        format!("{signing_input}.{s_b64}")
    }

    #[tokio::test]
    async fn rs256_jwt_verification_and_weak_or_tampered_rejection() {
        let rsa_key = RsaKeyPair::generate(KeySize::Rsa2048).unwrap();
        let (n, e) = extract_rsa_ne_from_pkcs1_der(rsa_key.public_key().as_ref());
        let jwks = json!({
            "keys": [{
                "kty": "RSA",
                "use": "sig",
                "alg": "RS256",
                "kid": "rsa-2048-1",
                "n": URL_SAFE_NO_PAD.encode(&n),
                "e": URL_SAFE_NO_PAD.encode(&e),
            }]
        });

        let verifier = JwksVerifier::new(JwksVerifierConfig {
            local_jwks: Some(jwks),
            allowed_issuers: vec!["https://idp.example.com".into()],
            required_audience: Some("synapse-gateway".into()),
            leeway_secs: 30,
            ..JwksVerifierConfig::default()
        })
        .unwrap();

        let now = 1_700_000_000i64;
        let token = sign_rs256_jwt(
            &rsa_key,
            &json!({"alg": "RS256", "typ": "JWT", "kid": "rsa-2048-1"}),
            &json!({
                "iss": "https://idp.example.com",
                "sub": "user-42",
                "aud": ["other-service", "synapse-gateway"],
                "exp": now + 300,
                "nbf": now - 5,
                "tenant": "acme",
                "scp": ["mcp:tools", "mcp:read"],
                "act": {"sub": "spiffe://prod.local/ns/default/sa/agent"},
                "cnf": {"jkt": "jkt-thumbprint-123"},
            }),
        );

        let verified = verifier.verify_at(&token, now).await.unwrap();
        assert_eq!(
            verified,
            VerifiedToken {
                sub: "user-42".into(),
                tenant: Some("acme".into()),
                agent_id: Some("spiffe://prod.local/ns/default/sa/agent".into()),
                scopes: vec!["mcp:tools".into(), "mcp:read".into()],
                cnf_jkt: Some("jkt-thumbprint-123".into()),
                iss: "https://idp.example.com".into(),
                exp: now + 300,
            }
        );

        // RFC 7515 / RFC 9068 media-type prefixed `typ` headers (`application/jwt`, `application/at+jwt`) are accepted.
        for accepted_typ in [
            "application/jwt",
            "application/at+jwt",
            "APPLICATION/AT+JWT",
        ] {
            let media_tok = sign_rs256_jwt(
                &rsa_key,
                &json!({"alg": "RS256", "typ": accepted_typ, "kid": "rsa-2048-1"}),
                &json!({
                    "iss": "https://idp.example.com",
                    "sub": "user-42",
                    "aud": "synapse-gateway",
                    "exp": now + 300,
                }),
            );
            assert_eq!(
                verifier.verify_at(&media_tok, now).await.unwrap().sub,
                "user-42"
            );
        }

        // Tampered payload with original signature must fail verification.
        let parts: Vec<&str> = token.split('.').collect();
        let tampered_payload = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({
                "iss": "https://idp.example.com",
                "sub": "admin",
                "aud": "synapse-gateway",
                "exp": now + 300,
            }))
            .unwrap(),
        );
        let tampered_token = format!("{}.{}.{}", parts[0], tampered_payload, parts[2]);
        assert!(matches!(
            verifier.verify_at(&tampered_token, now).await,
            Err(IdentityError::InvalidToken(_))
        ));

        // Weak 1024-bit RSA key (128-byte modulus) MUST be rejected!
        let mut weak_n = vec![0x81u8; 128];
        weak_n[127] = 0x01;
        let weak_jwks = json!({
            "keys": [{
                "kty": "RSA",
                "kid": "weak-1024",
                "n": URL_SAFE_NO_PAD.encode(&weak_n),
                "e": URL_SAFE_NO_PAD.encode([0x01, 0x00, 0x01]),
            }]
        });
        assert!(matches!(
            JwksVerifier::new(JwksVerifierConfig {
                local_jwks: Some(weak_jwks),
                allowed_issuers: vec!["https://idp.example.com".into()],
                ..JwksVerifierConfig::default()
            }),
            Err(IdentityError::InvalidToken(_))
        ));

        // Even public exponent `e` MUST be rejected!
        let even_e_jwks = json!({
            "keys": [{
                "kty": "RSA",
                "kid": "even-e",
                "n": URL_SAFE_NO_PAD.encode(&n),
                "e": URL_SAFE_NO_PAD.encode([0x01, 0x00, 0x02]),
            }]
        });
        assert!(matches!(
            JwksVerifier::new(JwksVerifierConfig {
                local_jwks: Some(even_e_jwks),
                allowed_issuers: vec!["https://idp.example.com".into()],
                ..JwksVerifierConfig::default()
            }),
            Err(IdentityError::InvalidToken(_))
        ));
    }

    #[tokio::test]
    async fn rejects_cross_jwt_dpop_confusion_alg_none_and_bad_claims() {
        // Fail-closed when allowed_issuers is empty.
        let signer = StsSigner::ephemeral("https://sts.synapse.local").unwrap();
        assert!(matches!(
            JwksVerifier::new(JwksVerifierConfig {
                local_jwks: Some(signer.jwks_json()),
                allowed_issuers: vec![],
                ..JwksVerifierConfig::default()
            }),
            Err(IdentityError::InvalidToken(_))
        ));

        let verifier = JwksVerifier::new(JwksVerifierConfig {
            local_jwks: Some(signer.jwks_json()),
            allowed_issuers: vec!["https://sts.synapse.local".into()],
            required_audience: Some("synapse-gateway".into()),
            leeway_secs: 60,
            ..JwksVerifierConfig::default()
        })
        .unwrap();

        let now = 1_700_000_000i64;

        // 1. Cross-JWT confusion: a valid RFC 9449 `dpop+jwt` proof MUST be rejected!
        let dpop = DpopSigner::generate().unwrap();
        let dpop_proof = dpop
            .sign_proof_at(
                "POST",
                "https://sts.synapse.local/oauth/token",
                None,
                now,
                "jti-1",
            )
            .unwrap();
        let err = verifier.verify_at(&dpop_proof, now).await.unwrap_err();
        assert!(matches!(err, IdentityError::InvalidToken(ref msg) if msg.contains("dpop+jwt")));

        // 2. `alg: "none"` MUST be rejected!
        let none_hdr = URL_SAFE_NO_PAD.encode(br#"{"alg":"none","typ":"JWT"}"#);
        let none_pay = URL_SAFE_NO_PAD
            .encode(br#"{"iss":"https://sts.synapse.local","sub":"alice","aud":"synapse-gateway","exp":1700000300}"#);
        let none_jwt = format!("{none_hdr}.{none_pay}.AAAA");
        assert!(matches!(
            verifier.verify_at(&none_jwt, now).await,
            Err(IdentityError::InvalidToken(_))
        ));

        // 3. Expired `exp` (beyond leeway) rejected.
        let (valid_jwt, _) = signer
            .mint_access_token_at(
                &MintTokenParams {
                    sub: "alice".into(),
                    aud: Some("synapse-gateway".into()),
                    tenant: Some("acme".into()),
                    scopes: vec!["read".into()],
                    agent_id: None,
                    cnf_jkt: None,
                    ttl_secs: 100,
                },
                now,
            )
            .unwrap();
        assert!(verifier.verify_at(&valid_jwt, now + 160).await.is_ok());
        assert!(matches!(
            verifier.verify_at(&valid_jwt, now + 161).await,
            Err(IdentityError::InvalidToken(_))
        ));

        // 4. Future `nbf` (beyond leeway) rejected.
        assert!(verifier.verify_at(&valid_jwt, now - 60).await.is_ok());
        assert!(matches!(
            verifier.verify_at(&valid_jwt, now - 61).await,
            Err(IdentityError::InvalidToken(_))
        ));

        // 5. Wrong `iss` rejected.
        let untrusted_signer = StsSigner::ephemeral("https://evil.example.com").unwrap();
        let wrong_iss_verifier = JwksVerifier::new(JwksVerifierConfig {
            local_jwks: Some(untrusted_signer.jwks_json()),
            allowed_issuers: vec!["https://sts.synapse.local".into()],
            ..JwksVerifierConfig::default()
        })
        .unwrap();
        let (wrong_iss_jwt, _) = untrusted_signer
            .mint_access_token_at(
                &MintTokenParams {
                    sub: "alice".into(),
                    aud: Some("synapse-gateway".into()),
                    tenant: None,
                    scopes: vec![],
                    agent_id: None,
                    cnf_jkt: None,
                    ttl_secs: 300,
                },
                now,
            )
            .unwrap();
        assert!(matches!(
            wrong_iss_verifier.verify_at(&wrong_iss_jwt, now).await,
            Err(IdentityError::InvalidToken(_))
        ));

        // 6. Wrong `aud` (string form and array form) rejected.
        let (wrong_aud_str_jwt, _) = signer
            .mint_access_token_at(
                &MintTokenParams {
                    sub: "alice".into(),
                    aud: Some("other-audience".into()),
                    tenant: None,
                    scopes: vec![],
                    agent_id: None,
                    cnf_jkt: None,
                    ttl_secs: 300,
                },
                now,
            )
            .unwrap();
        assert!(matches!(
            verifier.verify_at(&wrong_aud_str_jwt, now).await,
            Err(IdentityError::InvalidToken(_))
        ));

        let rsa_key = RsaKeyPair::generate(KeySize::Rsa2048).unwrap();
        let (n, e) = extract_rsa_ne_from_pkcs1_der(rsa_key.public_key().as_ref());
        let rsa_verifier = JwksVerifier::new(JwksVerifierConfig {
            local_jwks: Some(json!({
                "keys": [{
                    "kty": "RSA",
                    "kid": "k-arr",
                    "n": URL_SAFE_NO_PAD.encode(&n),
                    "e": URL_SAFE_NO_PAD.encode(&e),
                }]
            })),
            allowed_issuers: vec!["https://sts.synapse.local".into()],
            required_audience: Some("synapse-gateway".into()),
            ..JwksVerifierConfig::default()
        })
        .unwrap();
        let wrong_aud_arr_jwt = sign_rs256_jwt(
            &rsa_key,
            &json!({"alg": "RS256", "kid": "k-arr"}),
            &json!({
                "iss": "https://sts.synapse.local",
                "sub": "alice",
                "aud": ["svc-a", "svc-b"],
                "exp": now + 300,
            }),
        );
        assert!(matches!(
            rsa_verifier.verify_at(&wrong_aud_arr_jwt, now).await,
            Err(IdentityError::InvalidToken(_))
        ));
    }

    /// `rejected_audience_prefixes` must refuse a token outright whenever its
    /// `aud` starts with one of the configured prefixes — even when
    /// `required_audience` is `None`, which is exactly the gap Synapse's own
    /// push-notification delivery JWTs exploit if this check didn't exist:
    /// a verifier with no required audience accepts any correctly-signed
    /// token from a trusted issuer, including one minted for a narrow,
    /// single-purpose use. A token whose `aud` does not match any prefix —
    /// or that carries no `aud` at all — must be unaffected.
    #[tokio::test]
    async fn rejected_audience_prefixes_refuse_a_matching_aud_even_with_no_required_audience() {
        let signer = StsSigner::ephemeral("https://sts.synapse.local").unwrap();
        let verifier = JwksVerifier::new(JwksVerifierConfig {
            local_jwks: Some(signer.jwks_json()),
            allowed_issuers: vec!["https://sts.synapse.local".into()],
            required_audience: None,
            rejected_audience_prefixes: vec!["push:".into()],
            ..JwksVerifierConfig::default()
        })
        .unwrap();
        let now = 1_700_000_000i64;

        // A push-shaped audience (the receiver's own origin, prefixed) must
        // be refused outright, with no `required_audience` in play at all.
        let (push_jwt, _) = signer
            .mint_access_token_at(
                &MintTokenParams {
                    sub: "task:abc-123".into(),
                    aud: Some("push:https://partner.example.com".into()),
                    tenant: None,
                    scopes: vec!["push".into()],
                    agent_id: None,
                    cnf_jkt: None,
                    ttl_secs: 300,
                },
                now,
            )
            .unwrap();
        let err = verifier.verify_at(&push_jwt, now).await.unwrap_err();
        assert!(
            matches!(err, IdentityError::InvalidToken(ref msg) if msg.contains("reserved audience")),
            "unexpected error: {err:?}"
        );

        // An ordinary token with an unrelated `aud` must still be accepted —
        // this check is purely additive, not a new general restriction.
        let (ordinary_jwt, _) = signer
            .mint_access_token_at(
                &MintTokenParams {
                    sub: "alice".into(),
                    aud: Some("synapse-gateway".into()),
                    tenant: None,
                    scopes: vec![],
                    agent_id: None,
                    cnf_jkt: None,
                    ttl_secs: 300,
                },
                now,
            )
            .unwrap();
        assert!(verifier.verify_at(&ordinary_jwt, now).await.is_ok());

        // A token with no `aud` claim at all must also still be accepted —
        // nothing to match, so nothing is rejected by this check alone.
        let (no_aud_jwt, _) = signer
            .mint_access_token_at(
                &MintTokenParams {
                    sub: "alice".into(),
                    aud: None,
                    tenant: None,
                    scopes: vec![],
                    agent_id: None,
                    cnf_jkt: None,
                    ttl_secs: 300,
                },
                now,
            )
            .unwrap();
        assert!(verifier.verify_at(&no_aud_jwt, now).await.is_ok());
    }

    async fn advance_clock(duration: Duration) {
        tokio::time::pause();
        tokio::time::advance(duration).await;
        tokio::time::resume();
    }

    #[tokio::test]
    async fn remote_jwks_wiremock_caching_rotation_and_rate_limiting() {
        let server = MockServer::start().await;
        let signer_v1 = StsSigner::ephemeral("https://idp.synapse.local").unwrap();
        let signer_v2 = StsSigner::ephemeral("https://idp.synapse.local").unwrap();
        let signer_unknown = StsSigner::ephemeral("https://idp.synapse.local").unwrap();

        let mock_v1 = Mock::given(method("GET"))
            .and(path("/.well-known/jwks.json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(signer_v1.jwks_json()))
            .mount_as_scoped(&server)
            .await;

        let verifier = Arc::new(
            JwksVerifier::new(JwksVerifierConfig {
                remote_jwks_url: Some(format!("{}/.well-known/jwks.json", server.uri())),
                allowed_issuers: vec!["https://idp.synapse.local".into()],
                required_audience: Some("synapse-gateway".into()),
                cache_ttl: Duration::from_secs(300),
                min_refresh_interval: Duration::from_secs(60),
                ..JwksVerifierConfig::default()
            })
            .unwrap(),
        );

        let now = 1_700_000_000i64;
        let (tok_v1, _) = signer_v1
            .mint_access_token_at(
                &MintTokenParams {
                    sub: "alice".into(),
                    aud: Some("synapse-gateway".into()),
                    tenant: Some("acme".into()),
                    scopes: vec!["mcp:read".into()],
                    agent_id: None,
                    cnf_jkt: None,
                    ttl_secs: 300,
                },
                now,
            )
            .unwrap();

        // First verification fetches JWKS once; subsequent verifications hit in-memory cache.
        for _ in 0..5 {
            let verified = verifier.verify_at(&tok_v1, now).await.unwrap();
            assert_eq!(verified.sub, "alice");
        }
        assert_eq!(mock_v1.received_requests().await.len(), 1);

        // Rapid unknown-`kid` spam within `min_refresh_interval` (e.g. +30s < 60s) MUST NOT hit wiremock!
        advance_clock(Duration::from_secs(30)).await;
        let (tok_unknown, _) = signer_unknown
            .mint_access_token_at(
                &MintTokenParams {
                    sub: "mallory".into(),
                    aud: Some("synapse-gateway".into()),
                    tenant: None,
                    scopes: vec![],
                    agent_id: None,
                    cnf_jkt: None,
                    ttl_secs: 300,
                },
                now,
            )
            .unwrap();
        for _ in 0..10 {
            assert!(verifier.verify_at(&tok_unknown, now).await.is_err());
        }
        assert_eq!(mock_v1.received_requests().await.len(), 1);

        // Simulate a transient IdP HTTP 503 after `cache_ttl` (300s) expires: the first request
        // attempts a refresh, observes 503, and MUST gracefully fall back to cached `signer_v1`!
        drop(mock_v1);
        let mock_503 = Mock::given(method("GET"))
            .and(path("/.well-known/jwks.json"))
            .respond_with(ResponseTemplate::new(503))
            .mount_as_scoped(&server)
            .await;
        advance_clock(Duration::from_secs(280)).await; // total +310s >= 300s cache_ttl
        assert_eq!(verifier.verify_at(&tok_v1, now).await.unwrap().sub, "alice");
        assert_eq!(mock_503.received_requests().await.len(), 1);

        // Swap remote IdP JWKS to rotated `signer_v2`.
        drop(mock_503);
        let mock_v2 = Mock::given(method("GET"))
            .and(path("/.well-known/jwks.json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(signer_v2.jwks_json()))
            .mount_as_scoped(&server)
            .await;

        // Advance past `min_refresh_interval` (61s >= 60s), then fire 8 concurrent verifications
        // with rotated key `tok_v2` — coalescing gate MUST perform exactly 1 HTTP fetch!
        advance_clock(Duration::from_secs(61)).await;

        let (tok_v2, _) = signer_v2
            .mint_access_token_at(
                &MintTokenParams {
                    sub: "bob".into(),
                    aud: Some("synapse-gateway".into()),
                    tenant: Some("acme".into()),
                    scopes: vec!["mcp:write".into()],
                    agent_id: None,
                    cnf_jkt: None,
                    ttl_secs: 300,
                },
                now,
            )
            .unwrap();

        let mut handles = Vec::new();
        for _ in 0..8 {
            let v = Arc::clone(&verifier);
            let t = tok_v2.clone();
            handles.push(tokio::spawn(async move { v.verify_at(&t, now).await }));
        }
        for h in handles {
            let res = h.await.unwrap().unwrap();
            assert_eq!(res.sub, "bob");
        }
        assert_eq!(mock_v2.received_requests().await.len(), 1);

        // Rapid unknown-`kid` spam immediately after rotation refresh is again rate-limited to 0 extra calls!
        for _ in 0..10 {
            assert!(verifier.verify_at(&tok_unknown, now).await.is_err());
        }
        assert_eq!(mock_v2.received_requests().await.len(), 1);
    }

    #[tokio::test]
    async fn kidless_jwt_matching_jwk_hygiene_and_oversized_remote_jwks_rejection() {
        let rsa_key_1 = RsaKeyPair::generate(KeySize::Rsa2048).unwrap();
        let (n1, e1) = extract_rsa_ne_from_pkcs1_der(rsa_key_1.public_key().as_ref());
        let rsa_key_2 = RsaKeyPair::generate(KeySize::Rsa2048).unwrap();
        let (n2, e2) = extract_rsa_ne_from_pkcs1_der(rsa_key_2.public_key().as_ref());

        // Single RS256 key -> JWT omitting `kid` succeeds!
        let single_verifier = JwksVerifier::new(JwksVerifierConfig {
            local_jwks: Some(json!({
                "keys": [{
                    "kty": "RSA",
                    "n": URL_SAFE_NO_PAD.encode(&n1),
                    "e": URL_SAFE_NO_PAD.encode(&e1),
                }]
            })),
            allowed_issuers: vec!["https://idp.example.com".into()],
            ..JwksVerifierConfig::default()
        })
        .unwrap();

        let now = 1_700_000_000i64;
        let kidless_jwt = sign_rs256_jwt(
            &rsa_key_1,
            &json!({"alg": "RS256", "typ": "JWT"}),
            &json!({
                "iss": "https://idp.example.com",
                "sub": "alice",
                "exp": now + 300,
            }),
        );
        assert_eq!(
            single_verifier
                .verify_at(&kidless_jwt, now)
                .await
                .unwrap()
                .sub,
            "alice"
        );

        // Two RS256 keys -> JWT omitting `kid` is ambiguous and MUST be rejected!
        let multi_verifier = JwksVerifier::new(JwksVerifierConfig {
            local_jwks: Some(json!({
                "keys": [
                    {
                        "kty": "RSA",
                        "kid": "k1",
                        "n": URL_SAFE_NO_PAD.encode(&n1),
                        "e": URL_SAFE_NO_PAD.encode(&e1),
                    },
                    {
                        "kty": "RSA",
                        "kid": "k2",
                        "n": URL_SAFE_NO_PAD.encode(&n2),
                        "e": URL_SAFE_NO_PAD.encode(&e2),
                    }
                ]
            })),
            allowed_issuers: vec!["https://idp.example.com".into()],
            ..JwksVerifierConfig::default()
        })
        .unwrap();
        assert!(matches!(
            multi_verifier.verify_at(&kidless_jwt, now).await,
            Err(IdentityError::InvalidToken(_))
        ));

        // Private key parameter `"d"` / `"k"`, zero-usable-key `"use": "enc"`-only JWKS, or
        // `kty`/`alg` contradictions MUST be rejected!
        for bad_jwk in [
            json!({
                "kty": "RSA",
                "n": URL_SAFE_NO_PAD.encode(&n1),
                "e": URL_SAFE_NO_PAD.encode(&e1),
                "d": "secret",
            }),
            json!({
                "kty": "oct",
                "k": URL_SAFE_NO_PAD.encode([7u8; 32]),
            }),
            json!({
                "kty": "RSA",
                "use": "enc",
                "n": URL_SAFE_NO_PAD.encode(&n1),
                "e": URL_SAFE_NO_PAD.encode(&e1),
            }),
            json!({
                "kty": "RSA",
                "alg": "ES256",
                "n": URL_SAFE_NO_PAD.encode(&n1),
                "e": URL_SAFE_NO_PAD.encode(&e1),
            }),
            json!({
                "kty": "EC",
                "crv": "P-256",
                "alg": "RS256",
                "x": "l8tFrhx-34tV3hRICRDY9zCkDlpBhF42UQUfWVAWBFs",
                "y": "9VE4jf_Ok_o64zbTTlcuNJajHmt6v9TDVrU0CdvGRDA",
            }),
        ] {
            assert!(matches!(
                JwksVerifier::new(JwksVerifierConfig {
                    local_jwks: Some(json!({ "keys": [bad_jwk] })),
                    allowed_issuers: vec!["https://idp.example.com".into()],
                    ..JwksVerifierConfig::default()
                }),
                Err(IdentityError::InvalidToken(_))
            ));
        }

        // Mixed real-world OIDC JWKS (`use: "enc"` + `ES384` + `RS384` + `OKP`/`EdDSA` + valid
        // `RS256` and `ES256` `"use": "sig"` keys) MUST succeed and verify both RS256 and ES256!
        let es256_signer = StsSigner::ephemeral("https://idp.example.com").unwrap();
        let es256_jwk = es256_signer.jwks_json()["keys"][0].clone();
        let mixed_jwks = json!({
            "keys": [
                {
                    "kty": "RSA",
                    "use": "enc",
                    "alg": "RSA-OAEP-256",
                    "kid": "rsa-enc-1",
                    "n": URL_SAFE_NO_PAD.encode(&n2),
                    "e": URL_SAFE_NO_PAD.encode(&e2),
                },
                {
                    "kty": "EC",
                    "use": "sig",
                    "crv": "P-384",
                    "alg": "ES384",
                    "kid": "ec-384-1",
                    "x": URL_SAFE_NO_PAD.encode([1u8; 48]),
                    "y": URL_SAFE_NO_PAD.encode([2u8; 48]),
                },
                {
                    "kty": "RSA",
                    "use": "sig",
                    "alg": "RS384",
                    "kid": "rsa-384-1",
                    "n": URL_SAFE_NO_PAD.encode(&n2),
                    "e": URL_SAFE_NO_PAD.encode(&e2),
                },
                {
                    "kty": "OKP",
                    "use": "sig",
                    "crv": "Ed25519",
                    "alg": "EdDSA",
                    "kid": "ed25519-1",
                    "x": URL_SAFE_NO_PAD.encode([3u8; 32]),
                },
                {
                    "kty": "RSA",
                    "use": "sig",
                    "alg": "RS256",
                    "kid": "rsa-sig-1",
                    "n": URL_SAFE_NO_PAD.encode(&n1),
                    "e": URL_SAFE_NO_PAD.encode(&e1),
                },
                es256_jwk,
            ]
        });

        let mixed_verifier = JwksVerifier::new(JwksVerifierConfig {
            local_jwks: Some(mixed_jwks),
            allowed_issuers: vec!["https://idp.example.com".into()],
            ..JwksVerifierConfig::default()
        })
        .unwrap();

        let rs256_tok = sign_rs256_jwt(
            &rsa_key_1,
            &json!({"alg": "RS256", "typ": "JWT", "kid": "rsa-sig-1"}),
            &json!({
                "iss": "https://idp.example.com",
                "sub": "rsa-user",
                "exp": now + 300,
            }),
        );
        assert_eq!(
            mixed_verifier.verify_at(&rs256_tok, now).await.unwrap().sub,
            "rsa-user"
        );

        let (es256_tok, _) = es256_signer
            .mint_access_token_at(
                &MintTokenParams {
                    sub: "ec-user".into(),
                    aud: None,
                    tenant: None,
                    scopes: vec![],
                    agent_id: None,
                    cnf_jkt: None,
                    ttl_secs: 300,
                },
                now,
            )
            .unwrap();
        assert_eq!(
            mixed_verifier.verify_at(&es256_tok, now).await.unwrap().sub,
            "ec-user"
        );

        // Oversized (> 256 KiB) remote JWKS response MUST be rejected!
        let server = MockServer::start().await;
        let huge_body = "x".repeat(MAX_JWKS_BODY_BYTES + 1024);
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(ResponseTemplate::new(200).set_body_string(huge_body))
            .mount(&server)
            .await;

        let oversized_verifier = JwksVerifier::new(JwksVerifierConfig {
            remote_jwks_url: Some(format!("{}/jwks", server.uri())),
            allowed_issuers: vec!["https://idp.example.com".into()],
            ..JwksVerifierConfig::default()
        })
        .unwrap();
        assert!(matches!(
            oversized_verifier.verify_at(&kidless_jwt, now).await,
            Err(IdentityError::InvalidToken(_))
        ));
    }
}
