//! SPIFFE X.509-SVID mTLS listener, built-in OAuth 2.0 STS endpoints, and
//! `Disabled | Permissive | Strict` DPoP / Bearer request authentication.

use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use axum::extract::{FromRequest, Request, State};
use axum::http::{header, Extensions, HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use hyper_util::service::TowerToHyperService;
use rustls::pki_types::CertificateDer;
use serde_json::json;
use synapse_identity::{
    canonical_htu, extract_spiffe_id_from_der, DpopVerifier, IdentityError, JwksVerifier,
    JwksVerifierConfig, PeerSpiffeId, SpiffeCredentials, SpiffeId, SpiffeSourceConfig, StsConfig,
    StsEngine, StsSigner, TokenExchangeRequest, TrustedAgentRule,
};

use crate::config::{validate_public_url, AuthMode, IdentitySettings};
use crate::error::GatewayError;
use crate::gateway::RequestCtx;
use crate::telemetry::GatewayMetrics;

const SPIFFE_WATCHER_INTERVAL: Duration = Duration::from_secs(30);
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_TLS_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

const WWW_AUTH_MISSING: &str = r#"DPoP algs="ES256", Bearer"#;
const WWW_AUTH_DPOP_INVALID_TOKEN: &str = r#"DPoP error="invalid_token", algs="ES256""#;
const WWW_AUTH_DPOP_INVALID_PROOF: &str = r#"DPoP error="invalid_dpop_proof", algs="ES256""#;
const WWW_AUTH_DPOP_INVALID_REQUEST: &str = r#"DPoP error="invalid_request", algs="ES256""#;
const WWW_AUTH_BEARER_INVALID_TOKEN: &str = r#"Bearer error="invalid_token""#;
const WWW_AUTH_BEARER_INVALID_REQUEST: &str = r#"Bearer error="invalid_request""#;

/// Connection extension attached by [`serve_tls`] to indicate an HTTPS transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TlsConnectionMarker;

/// Request extension populated by gateway authentication middleware.
#[derive(Debug, Clone)]
pub struct AuthenticatedCtx(pub RequestCtx);

/// Audience prefix `tasks/push.rs`'s `mint_push_jwt` stamps on every signed
/// push-delivery JWT (`"{PUSH_JWT_AUDIENCE_PREFIX}{receiver_origin}"`), and
/// that this module's own gateway-facing [`JwksVerifier`] refuses outright
/// via `rejected_audience_prefixes` in [`GatewayAuth::from_settings`]. A
/// push-delivery token is scoped to one specific webhook receiver and must
/// never be usable as a general bearer credential against this gateway's
/// own protected API surface, even in an `SYNAPSE_OIDC_AUDIENCE`-unset
/// deployment where that surface otherwise requires no audience at all.
/// `pub` (not `pub(crate)`) so both `tasks/push.rs`, within this crate, and
/// this crate's own integration tests can reference the exact same
/// constant rather than a second string that must be kept in sync by hand.
pub const PUSH_JWT_AUDIENCE_PREFIX: &str = "push:";

/// Shared inbound authenticator, JWKS publisher, and RFC 8693 STS engine for `synapse-gateway`.
#[derive(Clone)]
pub struct GatewayAuth {
    mode: AuthMode,
    public_url: Option<String>,
    dpop_verifier: Arc<DpopVerifier>,
    sts_signer: Option<Arc<StsSigner>>,
    jwks_verifier: Option<Arc<JwksVerifier>>,
    sts_engine: Option<Arc<StsEngine>>,
    metrics: Arc<GatewayMetrics>,
}

impl fmt::Debug for GatewayAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GatewayAuth")
            .field("mode", &self.mode)
            .field("public_url", &self.public_url)
            .field("sts_enabled", &self.sts_engine.is_some())
            .field("jwks_enabled", &self.jwks_verifier.is_some())
            .finish()
    }
}

impl Default for GatewayAuth {
    fn default() -> Self {
        Self::disabled()
    }
}

impl GatewayAuth {
    /// Construct a no-op `Disabled` authenticator (preserves legacy header attribution).
    pub fn disabled() -> Self {
        Self {
            mode: AuthMode::Disabled,
            public_url: None,
            dpop_verifier: Arc::new(DpopVerifier::default()),
            sts_signer: None,
            jwks_verifier: None,
            sts_engine: None,
            metrics: GatewayMetrics::noop(),
        }
    }

    /// Construct [`GatewayAuth`] from [`IdentitySettings`] and [`GatewayMetrics`].
    pub fn from_settings(
        settings: &IdentitySettings,
        metrics: Arc<GatewayMetrics>,
    ) -> anyhow::Result<Self> {
        if settings.oidc_jwks_url.is_some() && settings.oidc_issuer.is_none() {
            anyhow::bail!("SYNAPSE_OIDC_ISSUER is required when SYNAPSE_OIDC_JWKS_URL is set");
        }
        let normalized_public_url = settings
            .public_url
            .as_deref()
            .map(validate_public_url)
            .transpose()?;

        let dpop_verifier = Arc::new(DpopVerifier::default());

        let sts_signer = if let Some(ref key_path) = settings.sts_signing_key_path {
            Some(Arc::new(
                StsSigner::from_pem_file(key_path, &settings.sts_issuer)
                    .with_context(|| format!("loading STS signing key '{}'", key_path))?,
            ))
        } else if settings.sts_ephemeral_key {
            Some(Arc::new(
                StsSigner::ephemeral(&settings.sts_issuer)
                    .context("generating ephemeral STS signing key")?,
            ))
        } else {
            None
        };

        if settings.mode == AuthMode::Strict
            && sts_signer.is_none()
            && settings.oidc_jwks_url.is_none()
        {
            anyhow::bail!(
                "SYNAPSE_AUTH_MODE=strict requires SYNAPSE_STS_SIGNING_KEY_PATH, SYNAPSE_STS_EPHEMERAL_KEY=true, or SYNAPSE_OIDC_JWKS_URL"
            );
        }

        let jwks_verifier = if sts_signer.is_some() || settings.oidc_jwks_url.is_some() {
            let mut allowed_issuers = Vec::new();
            if sts_signer.is_some() {
                allowed_issuers.push(settings.sts_issuer.clone());
            }
            if let Some(ref oidc_iss) = settings.oidc_issuer {
                if !allowed_issuers.contains(oidc_iss) {
                    allowed_issuers.push(oidc_iss.clone());
                }
            }
            // Whenever this gateway holds its own signing key, it can mint
            // Task 9 push-delivery JWTs under that same key/issuer — and
            // this is the verifier those tokens would otherwise be replayed
            // against, since `local_jwks`/`allowed_issuers` above already
            // include this signer. Refuse that audience shape outright,
            // regardless of `required_audience` (which is `None` by
            // default and so would otherwise impose no restriction at all).
            let rejected_audience_prefixes = if sts_signer.is_some() {
                vec![PUSH_JWT_AUDIENCE_PREFIX.to_string()]
            } else {
                Vec::new()
            };
            let verifier = JwksVerifier::new(JwksVerifierConfig {
                local_jwks: sts_signer.as_ref().map(|s| s.jwks_json()),
                remote_jwks_url: settings.oidc_jwks_url.clone(),
                allowed_issuers,
                required_audience: settings.oidc_audience.clone(),
                rejected_audience_prefixes,
                ..JwksVerifierConfig::default()
            })
            .context("building gateway JWKS verifier")?;
            Some(Arc::new(verifier))
        } else {
            None
        };

        let sts_engine = if let Some(ref signer) = sts_signer {
            let subject_verifier = match (&settings.oidc_jwks_url, &settings.oidc_issuer) {
                (Some(url), Some(iss)) => Some(Arc::new(
                    JwksVerifier::new(JwksVerifierConfig {
                        local_jwks: None,
                        remote_jwks_url: Some(url.clone()),
                        allowed_issuers: vec![iss.clone()],
                        required_audience: settings.oidc_audience.clone(),
                        ..JwksVerifierConfig::default()
                    })
                    .context("building external OIDC subject_token verifier for STS")?,
                )),
                _ => None,
            };

            let default_token_url = match normalized_public_url.as_deref() {
                Some(base) => format!("{}/oauth/token", base.trim_end_matches('/')),
                None => "https://localhost/oauth/token".to_string(),
            };
            let mut sts_cfg =
                StsConfig::new(default_token_url).context("configuring STS token_endpoint_url")?;
            if let Some(ref aud) = settings.oidc_audience {
                sts_cfg.audience = Some(aud.clone());
            }
            sts_cfg.trusted_agents = settings
                .sts_trusted_agents
                .iter()
                .map(|rule| {
                    TrustedAgentRule::parse(rule).with_context(|| {
                        format!("parsing SYNAPSE_STS_TRUSTED_AGENTS rule '{rule}'")
                    })
                })
                .collect::<anyhow::Result<Vec<_>>>()?;

            Some(Arc::new(
                StsEngine::new(
                    Arc::clone(signer),
                    Arc::clone(&dpop_verifier),
                    subject_verifier,
                    sts_cfg,
                )
                .context("building STS engine")?,
            ))
        } else {
            None
        };

        Ok(Self {
            mode: settings.mode,
            public_url: normalized_public_url,
            dpop_verifier,
            sts_signer,
            jwks_verifier,
            sts_engine,
            metrics,
        })
    }

    /// Active [`AuthMode`].
    pub fn mode(&self) -> AuthMode {
        self.mode
    }

    /// Configured canonical public origin URL, when set (`SYNAPSE_PUBLIC_URL`).
    pub fn public_url(&self) -> Option<&str> {
        self.public_url.as_deref()
    }

    /// Underlying [`StsSigner`], when built-in STS is enabled.
    pub fn sts_signer(&self) -> Option<&Arc<StsSigner>> {
        self.sts_signer.as_ref()
    }

    /// Underlying [`StsEngine`], when built-in STS is enabled.
    pub fn sts_engine(&self) -> Option<&Arc<StsEngine>> {
        self.sts_engine.as_ref()
    }

    /// Underlying [`JwksVerifier`], when STS or OIDC verification is enabled.
    pub fn jwks_verifier(&self) -> Option<&Arc<JwksVerifier>> {
        self.jwks_verifier.as_ref()
    }

    /// Shared [`DpopVerifier`].
    pub fn dpop_verifier(&self) -> &Arc<DpopVerifier> {
        &self.dpop_verifier
    }

    /// Reconstruct and validate the expected HTTP target URI (`htu`) for DPoP verification.
    pub fn resolve_htu(
        &self,
        headers: &HeaderMap,
        uri: &Uri,
        extensions: &Extensions,
        path_override: Option<&str>,
    ) -> Result<String, GatewayError> {
        let path = path_override.unwrap_or_else(|| uri.path());
        if !path.starts_with('/') || path.contains(['?', '#']) {
            return Err(invalid_htu_error("invalid HTTP request target path"));
        }

        if let Some(ref base) = self.public_url {
            let candidate = format!("{}{path}", base.trim_end_matches('/'));
            return canonical_htu(&candidate)
                .map_err(|_| invalid_htu_error("invalid public_url or request path"));
        }

        let is_tls = extensions.get::<TlsConnectionMarker>().is_some()
            || extensions
                .get::<PeerSpiffeId>()
                .is_some_and(|p| p.0.is_some())
            || uri.scheme_str() == Some("https");
        let scheme = if is_tls { "https" } else { "http" };

        let mut host_headers = headers.get_all(header::HOST).iter();
        let validated_host_hdr = match host_headers.next() {
            Some(raw_val) => {
                if host_headers.next().is_some() {
                    return Err(invalid_htu_error("multiple Host headers are not permitted"));
                }
                let raw_str = raw_val
                    .to_str()
                    .map_err(|_| invalid_htu_error("Host header contains non-ASCII bytes"))?;
                let trimmed = raw_str.trim();
                Some(validate_strict_host_authority(scheme, trimmed)?)
            }
            None => None,
        };

        let validated_uri_auth = match uri.authority() {
            Some(auth) => Some(validate_strict_host_authority(scheme, auth.as_str())?),
            None => None,
        };

        let host = match (validated_host_hdr, validated_uri_auth) {
            (Some(h), Some(u)) => {
                if !h.eq_ignore_ascii_case(u) {
                    return Err(invalid_htu_error(
                        "Host header does not match request URI authority",
                    ));
                }
                h
            }
            (Some(h), None) => h,
            (None, Some(u)) => u,
            (None, None) => "localhost",
        };

        let candidate = format!("{scheme}://{host}{path}");
        canonical_htu(&candidate).map_err(|_| invalid_htu_error("invalid request target URI"))
    }

    /// Authenticate an inbound HTTP request according to [`AuthMode`] and return a verified
    /// [`RequestCtx`].
    pub async fn resolve_authenticated_ctx(
        &self,
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        extensions: &Extensions,
    ) -> Result<RequestCtx, GatewayError> {
        let peer_spiffe = extensions.get::<PeerSpiffeId>().and_then(|p| p.0.as_ref());

        if self.mode == AuthMode::Disabled {
            return Ok(legacy_request_ctx_with_peer(headers, peer_spiffe));
        }

        let mode_str = self.mode.as_str();
        let mut auth_headers = headers.get_all(header::AUTHORIZATION).iter();
        let Some(raw_auth) = auth_headers.next() else {
            if headers.contains_key("dpop") {
                self.metrics.auth_request(mode_str, "dpop", "invalid_dpop");
                tracing::warn!(
                    target: "synapse::auth",
                    mode = mode_str,
                    scheme = "dpop",
                    "orphan DPoP header without Authorization rejected"
                );
                return Err(GatewayError::Unauthorized {
                    message: "DPoP proof header requires Authorization: DPoP <token>".into(),
                    www_authenticate: WWW_AUTH_DPOP_INVALID_REQUEST,
                });
            }
            return match self.mode {
                AuthMode::Disabled => Ok(legacy_request_ctx_with_peer(headers, peer_spiffe)),
                AuthMode::Permissive => {
                    self.metrics.auth_request("permissive", "none", "ok");
                    Ok(legacy_request_ctx_with_peer(headers, peer_spiffe))
                }
                AuthMode::Strict => {
                    self.metrics
                        .auth_request("strict", "none", "missing_credentials");
                    tracing::warn!(
                        target: "synapse::auth",
                        mode = "strict",
                        scheme = "none",
                        "missing authorization credentials"
                    );
                    Err(GatewayError::Unauthorized {
                        message: "missing authorization credentials".into(),
                        www_authenticate: WWW_AUTH_MISSING,
                    })
                }
            };
        };

        if auth_headers.next().is_some() {
            self.metrics
                .auth_request(mode_str, "other", "invalid_token");
            tracing::warn!(
                target: "synapse::auth",
                mode = mode_str,
                "multiple Authorization headers rejected"
            );
            return Err(GatewayError::Unauthorized {
                message: "multiple Authorization headers are not permitted".into(),
                www_authenticate: WWW_AUTH_BEARER_INVALID_REQUEST,
            });
        }

        let Ok(auth_str) = raw_auth.to_str() else {
            self.metrics
                .auth_request(mode_str, "other", "invalid_token");
            tracing::warn!(
                target: "synapse::auth",
                mode = mode_str,
                "non-ASCII Authorization header rejected"
            );
            return Err(GatewayError::Unauthorized {
                message: "invalid Authorization header encoding".into(),
                www_authenticate: WWW_AUTH_MISSING,
            });
        };

        let trimmed = auth_str.trim();
        let Some((scheme_raw, rest)) = trimmed.split_once(char::is_whitespace) else {
            let (scheme_label, www_auth) = if trimmed.eq_ignore_ascii_case("dpop") {
                ("dpop", WWW_AUTH_DPOP_INVALID_TOKEN)
            } else if trimmed.eq_ignore_ascii_case("bearer") {
                ("bearer", WWW_AUTH_BEARER_INVALID_TOKEN)
            } else {
                ("other", WWW_AUTH_MISSING)
            };
            self.metrics
                .auth_request(mode_str, scheme_label, "invalid_token");
            tracing::warn!(
                target: "synapse::auth",
                mode = mode_str,
                scheme = scheme_label,
                "malformed Authorization header missing token"
            );
            return Err(GatewayError::Unauthorized {
                message: "malformed Authorization header".into(),
                www_authenticate: www_auth,
            });
        };

        let token = rest.trim();
        if token.is_empty() || token.contains(char::is_whitespace) {
            let (scheme_label, www_auth) = if scheme_raw.eq_ignore_ascii_case("dpop") {
                ("dpop", WWW_AUTH_DPOP_INVALID_TOKEN)
            } else if scheme_raw.eq_ignore_ascii_case("bearer") {
                ("bearer", WWW_AUTH_BEARER_INVALID_TOKEN)
            } else {
                ("other", WWW_AUTH_MISSING)
            };
            self.metrics
                .auth_request(mode_str, scheme_label, "invalid_token");
            tracing::warn!(
                target: "synapse::auth",
                mode = mode_str,
                scheme = scheme_label,
                "Authorization token contains unexpected whitespace or is empty"
            );
            return Err(GatewayError::Unauthorized {
                message: "malformed access token".into(),
                www_authenticate: www_auth,
            });
        }

        if scheme_raw.eq_ignore_ascii_case("dpop") {
            self.verify_dpop_request(
                mode_str,
                method,
                uri,
                headers,
                extensions,
                peer_spiffe,
                token,
            )
            .await
        } else if scheme_raw.eq_ignore_ascii_case("bearer") {
            self.verify_bearer_request(mode_str, headers, peer_spiffe, token)
                .await
        } else {
            self.metrics
                .auth_request(mode_str, "other", "invalid_token");
            tracing::warn!(
                target: "synapse::auth",
                mode = mode_str,
                "unsupported Authorization scheme"
            );
            Err(GatewayError::Unauthorized {
                message: "unsupported Authorization scheme".into(),
                www_authenticate: WWW_AUTH_MISSING,
            })
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn verify_dpop_request(
        &self,
        mode_str: &str,
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        extensions: &Extensions,
        peer_spiffe: Option<&SpiffeId>,
        token: &str,
    ) -> Result<RequestCtx, GatewayError> {
        let Some(ref verifier) = self.jwks_verifier else {
            self.metrics.auth_request(mode_str, "dpop", "invalid_token");
            tracing::warn!(
                target: "synapse::auth",
                mode = mode_str,
                scheme = "dpop",
                "DPoP token presented while JWKS verification is not configured"
            );
            return Err(GatewayError::Unauthorized {
                message: "token verification is not configured".into(),
                www_authenticate: WWW_AUTH_DPOP_INVALID_TOKEN,
            });
        };

        let verified = match verifier.verify(token).await {
            Ok(v) => v,
            Err(err) => {
                self.metrics.auth_request(mode_str, "dpop", "invalid_token");
                tracing::warn!(
                    target: "synapse::auth",
                    mode = mode_str,
                    scheme = "dpop",
                    error = %err,
                    "DPoP access token verification failed"
                );
                return Err(GatewayError::Unauthorized {
                    message: "invalid access token".into(),
                    www_authenticate: WWW_AUTH_DPOP_INVALID_TOKEN,
                });
            }
        };

        let Some(ref expected_jkt) = verified.cnf_jkt else {
            self.metrics.auth_request(mode_str, "dpop", "invalid_token");
            tracing::warn!(
                target: "synapse::auth",
                mode = mode_str,
                scheme = "dpop",
                "token presented with DPoP scheme is missing cnf.jkt binding"
            );
            return Err(GatewayError::Unauthorized {
                message: "access token is missing DPoP key binding (cnf.jkt)".into(),
                www_authenticate: WWW_AUTH_DPOP_INVALID_TOKEN,
            });
        };

        let Some(dpop_hdr) = extract_single_dpop_header(headers) else {
            self.metrics.auth_request(mode_str, "dpop", "invalid_dpop");
            tracing::warn!(
                target: "synapse::auth",
                mode = mode_str,
                scheme = "dpop",
                "missing or invalid DPoP header"
            );
            return Err(GatewayError::Unauthorized {
                message: "missing or invalid DPoP proof header".into(),
                www_authenticate: WWW_AUTH_DPOP_INVALID_PROOF,
            });
        };

        let htu = match self.resolve_htu(headers, uri, extensions, None) {
            Ok(h) => h,
            Err(err) => {
                self.metrics.auth_request(mode_str, "dpop", "invalid_dpop");
                tracing::warn!(
                    target: "synapse::auth",
                    mode = mode_str,
                    scheme = "dpop",
                    "rejected DPoP request with malformed or mismatched Host authority"
                );
                return Err(err);
            }
        };
        if let Err(err) = self.dpop_verifier.verify_proof(
            dpop_hdr,
            method.as_str(),
            &htu,
            Some(token),
            Some(expected_jkt),
        ) {
            match err {
                IdentityError::ReplayDetected => {
                    self.metrics.auth_request(mode_str, "dpop", "replayed_jti");
                    tracing::warn!(
                        target: "synapse::auth",
                        mode = mode_str,
                        scheme = "dpop",
                        "DPoP proof replay detected"
                    );
                    return Err(GatewayError::Unauthorized {
                        message: "DPoP proof replay detected".into(),
                        www_authenticate: WWW_AUTH_DPOP_INVALID_PROOF,
                    });
                }
                other => {
                    self.metrics.auth_request(mode_str, "dpop", "invalid_dpop");
                    tracing::warn!(
                        target: "synapse::auth",
                        mode = mode_str,
                        scheme = "dpop",
                        error = %other,
                        "DPoP proof verification failed"
                    );
                    return Err(GatewayError::Unauthorized {
                        message: "invalid DPoP proof".into(),
                        www_authenticate: WWW_AUTH_DPOP_INVALID_PROOF,
                    });
                }
            }
        }

        if let (Some(peer), Some(ref act_sub)) = (peer_spiffe, &verified.agent_id) {
            if peer.as_str() != act_sub {
                self.metrics
                    .auth_request(mode_str, "dpop", "agent_mismatch");
                tracing::warn!(
                    target: "synapse::auth",
                    mode = mode_str,
                    scheme = "dpop",
                    peer_spiffe = %peer,
                    token_act_sub = %act_sub,
                    "mTLS SPIFFE ID does not match token act.sub"
                );
                return Err(GatewayError::Forbidden(
                    "mTLS SPIFFE ID does not match token act.sub".into(),
                ));
            }
        }

        self.metrics.auth_request(mode_str, "dpop", "ok");
        Ok(self.verified_request_ctx(headers, peer_spiffe, verified))
    }

    async fn verify_bearer_request(
        &self,
        mode_str: &str,
        headers: &HeaderMap,
        peer_spiffe: Option<&SpiffeId>,
        token: &str,
    ) -> Result<RequestCtx, GatewayError> {
        let Some(ref verifier) = self.jwks_verifier else {
            self.metrics
                .auth_request(mode_str, "bearer", "invalid_token");
            tracing::warn!(
                target: "synapse::auth",
                mode = mode_str,
                scheme = "bearer",
                "Bearer token presented while JWKS verification is not configured"
            );
            return Err(GatewayError::Unauthorized {
                message: "token verification is not configured".into(),
                www_authenticate: WWW_AUTH_BEARER_INVALID_TOKEN,
            });
        };

        let verified = match verifier.verify(token).await {
            Ok(v) => v,
            Err(err) => {
                self.metrics
                    .auth_request(mode_str, "bearer", "invalid_token");
                tracing::warn!(
                    target: "synapse::auth",
                    mode = mode_str,
                    scheme = "bearer",
                    error = %err,
                    "Bearer access token verification failed"
                );
                return Err(GatewayError::Unauthorized {
                    message: "invalid access token".into(),
                    www_authenticate: WWW_AUTH_BEARER_INVALID_TOKEN,
                });
            }
        };

        // RFC 9449 §7.1: sender-constrained tokens with `cnf.jkt` MUST NOT be accepted as Bearer.
        if verified.cnf_jkt.is_some() {
            self.metrics
                .auth_request(mode_str, "bearer", "dpop_required");
            tracing::warn!(
                target: "synapse::auth",
                mode = mode_str,
                scheme = "bearer",
                "rejected DPoP-bound token presented over Bearer scheme"
            );
            return Err(GatewayError::Unauthorized {
                message: "DPoP-bound access token requires DPoP authorization scheme".into(),
                www_authenticate: WWW_AUTH_DPOP_INVALID_REQUEST,
            });
        }

        if headers.contains_key("dpop") {
            self.metrics
                .auth_request(mode_str, "bearer", "invalid_dpop");
            tracing::warn!(
                target: "synapse::auth",
                mode = mode_str,
                scheme = "bearer",
                "rejected Bearer request carrying unexpected DPoP header"
            );
            return Err(GatewayError::Unauthorized {
                message: "DPoP proof header must not be sent with Bearer authorization scheme"
                    .into(),
                www_authenticate: WWW_AUTH_DPOP_INVALID_REQUEST,
            });
        }

        if let (Some(peer), Some(ref act_sub)) = (peer_spiffe, &verified.agent_id) {
            if peer.as_str() != act_sub {
                self.metrics
                    .auth_request(mode_str, "bearer", "agent_mismatch");
                tracing::warn!(
                    target: "synapse::auth",
                    mode = mode_str,
                    scheme = "bearer",
                    peer_spiffe = %peer,
                    token_act_sub = %act_sub,
                    "mTLS SPIFFE ID does not match token act.sub"
                );
                return Err(GatewayError::Forbidden(
                    "mTLS SPIFFE ID does not match token act.sub".into(),
                ));
            }
        }

        self.metrics.auth_request(mode_str, "bearer", "ok");
        Ok(self.verified_request_ctx(headers, peer_spiffe, verified))
    }

    fn verified_request_ctx(
        &self,
        headers: &HeaderMap,
        peer_spiffe: Option<&SpiffeId>,
        token: synapse_identity::VerifiedToken,
    ) -> RequestCtx {
        let tenant = token.tenant.or_else(|| {
            (self.mode == AuthMode::Permissive)
                .then(|| header_string(headers, "x-synapse-tenant"))
                .flatten()
        });
        let agent_id = peer_spiffe.map(ToString::to_string).or(token.agent_id);

        RequestCtx {
            tenant,
            workspace: header_string(headers, "x-synapse-workspace"),
            user: Some(token.sub),
            agent_id,
            scopes: token.scopes,
            thread: header_string(headers, "x-synapse-thread"),
            message: header_string(headers, "x-synapse-message"),
            user_task_type: header_string(headers, "x-synapse-user-task-type"),
            ai_task_type: header_string(headers, "x-synapse-ai-task-type"),
            request_id: None,
        }
    }
}

/// Extract legacy `x-synapse-*` attribution headers without cryptographic verification.
pub fn legacy_request_ctx(headers: &HeaderMap) -> RequestCtx {
    legacy_request_ctx_with_peer(headers, None)
}

fn legacy_request_ctx_with_peer(headers: &HeaderMap, peer_spiffe: Option<&SpiffeId>) -> RequestCtx {
    RequestCtx {
        tenant: header_string(headers, "x-synapse-tenant"),
        workspace: header_string(headers, "x-synapse-workspace"),
        user: header_string(headers, "x-synapse-user"),
        agent_id: peer_spiffe.map(ToString::to_string),
        scopes: Vec::new(),
        thread: header_string(headers, "x-synapse-thread"),
        message: header_string(headers, "x-synapse-message"),
        user_task_type: header_string(headers, "x-synapse-user-task-type"),
        ai_task_type: header_string(headers, "x-synapse-ai-task-type"),
        request_id: None,
    }
}

fn header_string(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

fn extract_single_dpop_header(headers: &HeaderMap) -> Option<&str> {
    let mut iter = headers.get_all("dpop").iter();
    let first = iter.next()?;
    if iter.next().is_some() {
        return None;
    }
    first.to_str().ok().map(str::trim).filter(|s| !s.is_empty())
}

fn invalid_htu_error(message: &str) -> GatewayError {
    GatewayError::Unauthorized {
        message: message.to_string(),
        www_authenticate: WWW_AUTH_DPOP_INVALID_REQUEST,
    }
}

fn validate_strict_host_authority<'a>(
    scheme: &str,
    host: &'a str,
) -> Result<&'a str, GatewayError> {
    if host.is_empty()
        || host
            .bytes()
            .any(|b| b <= 0x20 || b >= 0x7f || matches!(b, b'/' | b'?' | b'#' | b'@' | b'\\'))
    {
        return Err(invalid_htu_error(
            "Host header contains invalid authority characters",
        ));
    }

    let parsed_auth = axum::http::uri::Authority::from_str(host)
        .map_err(|_| invalid_htu_error("malformed HTTP Host authority"))?;
    if !parsed_auth.as_str().eq_ignore_ascii_case(host) {
        return Err(invalid_htu_error("non-canonical HTTP Host authority"));
    }

    let probe = format!("{scheme}://{host}");
    let parsed_url = reqwest::Url::parse(&probe)
        .map_err(|_| invalid_htu_error("Host header is not a valid URL authority"))?;
    if !parsed_url.username().is_empty()
        || parsed_url.password().is_some()
        || parsed_url.path() != "/"
        || parsed_url.query().is_some()
        || parsed_url.fragment().is_some()
        || parsed_url.host_str().is_none_or(str::is_empty)
    {
        return Err(invalid_htu_error(
            "Host authority contains forbidden URL components",
        ));
    }

    Ok(host)
}

/// Axum middleware enforcing [`GatewayAuth`] and rendering OpenAI-shaped [`GatewayError`]s.
pub async fn auth_middleware(
    State(auth): State<GatewayAuth>,
    mut req: Request,
    next: Next,
) -> Response {
    let is_tls = req.extensions().get::<TlsConnectionMarker>().is_some()
        || req
            .extensions()
            .get::<PeerSpiffeId>()
            .is_some_and(|p| p.0.is_some());
    if is_tls {
        req.extensions_mut().insert(synapse_a2a::A2aHttpsExtension);
    }
    match auth
        .resolve_authenticated_ctx(req.method(), req.uri(), req.headers(), req.extensions())
        .await
    {
        Ok(ctx) => {
            if let Some(meta) = req
                .extensions()
                .get::<crate::server::SharedRequestTraceMeta>()
            {
                meta.record_partial_ctx(&ctx);
            }
            req.extensions_mut().insert(AuthenticatedCtx(ctx));
            next.run(req).await
        }
        Err(err) => err.into_response(),
    }
}

/// `GET /.well-known/jwks.json` handler serving the local STS public JWKS when enabled.
pub async fn jwks_handler(State(auth): State<GatewayAuth>) -> Response {
    match auth.sts_signer() {
        Some(signer) => Json(signer.jwks_json()).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// `POST /oauth/token` RFC 8693 Token Exchange handler accepting form-urlencoded or JSON bodies.
pub async fn oauth_token_handler(State(auth): State<GatewayAuth>, req: Request) -> Response {
    let Some(sts) = auth.sts_engine().cloned() else {
        return StatusCode::NOT_FOUND.into_response();
    };

    let Some(peer_spiffe) = req
        .extensions()
        .get::<PeerSpiffeId>()
        .and_then(|p| p.0.clone())
    else {
        return oauth_error_response(
            StatusCode::UNAUTHORIZED,
            "invalid_client",
            "missing SPIFFE client certificate",
        );
    };

    let dpop_count = req.headers().get_all("dpop").iter().count();
    if dpop_count > 1 {
        return oauth_error_response(
            StatusCode::BAD_REQUEST,
            "invalid_dpop_proof",
            "multiple DPoP headers are not permitted",
        );
    }
    let dpop_header = match req.headers().get("dpop") {
        Some(raw) => match raw.to_str() {
            Ok(s) if !s.trim().is_empty() => s.trim().to_owned(),
            _ => {
                return oauth_error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_dpop_proof",
                    "missing or invalid DPoP proof header",
                );
            }
        },
        None => {
            return oauth_error_response(
                StatusCode::BAD_REQUEST,
                "invalid_dpop_proof",
                "missing DPoP proof header",
            );
        }
    };

    let expected_htu = match auth.resolve_htu(
        req.headers(),
        req.uri(),
        req.extensions(),
        Some("/oauth/token"),
    ) {
        Ok(htu) => htu,
        Err(err) => {
            return oauth_error_response(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                &err.to_string(),
            );
        }
    };

    let media_type = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|ct| ct.split(';').next())
        .map(|ct| ct.trim().to_ascii_lowercase())
        .unwrap_or_default();

    let token_req = if media_type == "application/json" {
        match Json::<TokenExchangeRequest>::from_request(req, &()).await {
            Ok(Json(parsed)) => parsed,
            Err(rej) if rej.status() == StatusCode::PAYLOAD_TOO_LARGE => {
                return oauth_error_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "invalid_request",
                    "request body exceeds 64 KiB limit",
                );
            }
            Err(rej) => {
                return oauth_error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_request",
                    &rej.body_text(),
                );
            }
        }
    } else if media_type == "application/x-www-form-urlencoded" || media_type.is_empty() {
        match axum::extract::Form::<TokenExchangeRequest>::from_request(req, &()).await {
            Ok(axum::extract::Form(parsed)) => parsed,
            Err(rej) if rej.status() == StatusCode::PAYLOAD_TOO_LARGE => {
                return oauth_error_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "invalid_request",
                    "request body exceeds 64 KiB limit",
                );
            }
            Err(rej) => {
                return oauth_error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_request",
                    &rej.body_text(),
                );
            }
        }
    } else {
        return oauth_error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "Content-Type must be application/x-www-form-urlencoded or application/json",
        );
    };

    match sts
        .exchange_with_htu(
            Some(&peer_spiffe),
            Some(dpop_header.as_str()),
            &token_req,
            &expected_htu,
        )
        .await
    {
        Ok(resp) => {
            let mut http_resp = (StatusCode::OK, Json(resp)).into_response();
            attach_no_store_headers(&mut http_resp);
            http_resp
        }
        Err(err) => {
            tracing::warn!(
                target: "synapse::auth",
                peer_spiffe = %peer_spiffe,
                error = %err,
                "OAuth token exchange rejected"
            );
            map_sts_error(err, true)
        }
    }
}

fn map_sts_error(err: IdentityError, has_peer_spiffe: bool) -> Response {
    match err {
        IdentityError::UntrustedAgent(msg) if !has_peer_spiffe => {
            oauth_error_response(StatusCode::UNAUTHORIZED, "invalid_client", &msg)
        }
        IdentityError::UntrustedAgent(msg) | IdentityError::UntrustedDomain(msg) => {
            oauth_error_response(StatusCode::FORBIDDEN, "unauthorized_client", &msg)
        }
        IdentityError::InvalidDpop(msg) => {
            oauth_error_response(StatusCode::BAD_REQUEST, "invalid_dpop_proof", &msg)
        }
        IdentityError::ReplayDetected => oauth_error_response(
            StatusCode::BAD_REQUEST,
            "invalid_dpop_proof",
            "DPoP proof replay detected",
        ),
        IdentityError::InvalidToken(msg) if msg.contains("unsupported grant_type") => {
            oauth_error_response(StatusCode::BAD_REQUEST, "unsupported_grant_type", &msg)
        }
        IdentityError::InvalidToken(msg) => {
            oauth_error_response(StatusCode::BAD_REQUEST, "invalid_grant", &msg)
        }
        other => oauth_error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            &other.to_string(),
        ),
    }
}

fn oauth_error_response(status: StatusCode, code: &str, description: &str) -> Response {
    let mut resp = (
        status,
        Json(json!({
            "error": code,
            "error_description": description,
        })),
    )
        .into_response();
    attach_no_store_headers(&mut resp);
    resp
}

fn attach_no_store_headers(resp: &mut Response) {
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp.headers_mut()
        .insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
}

/// Loaded `rustls::ServerConfig` paired with its live-reloading [`SpiffeCredentials`] handle
/// (when SPIFFE mTLS is active).
#[derive(Clone, Debug)]
pub struct TlsServerMaterial {
    pub tls_config: Arc<rustls::ServerConfig>,
    pub spiffe: Option<Arc<SpiffeCredentials>>,
}

impl From<Arc<rustls::ServerConfig>> for TlsServerMaterial {
    fn from(tls_config: Arc<rustls::ServerConfig>) -> Self {
        Self {
            tls_config,
            spiffe: None,
        }
    }
}

/// Build an optional [`TlsServerMaterial`] synchronously from [`IdentitySettings`].
///
/// The background SPIFFE SVID / bundle rotation watcher is started inside
/// [`serve_tls`] / [`serve_tls_with_shutdown`] and aborted automatically on shutdown.
pub fn build_tls_server_config(
    settings: &IdentitySettings,
) -> anyhow::Result<Option<TlsServerMaterial>> {
    if settings.spiffe_dir.is_some() || settings.spiffe_bundle_path.is_some() {
        if settings.spiffe_trust_domains.is_empty() {
            anyhow::bail!(
                "SPIFFE mTLS configuration requires non-empty SYNAPSE_SPIFFE_TRUST_DOMAINS"
            );
        }

        let src = match (
            &settings.tls_cert_path,
            &settings.tls_key_path,
            &settings.spiffe_bundle_path,
        ) {
            (Some(cert), Some(key), Some(bundle)) => SpiffeSourceConfig {
                cert_path: PathBuf::from(cert),
                key_path: PathBuf::from(key),
                bundle_path: PathBuf::from(bundle),
            },
            _ => {
                let Some(ref dir) = settings.spiffe_dir else {
                    anyhow::bail!(
                        "SYNAPSE_SPIFFE_BUNDLE_PATH requires SYNAPSE_TLS_CERT_PATH and SYNAPSE_TLS_KEY_PATH (or SYNAPSE_SPIFFE_DIR)"
                    );
                };
                let mut src = SpiffeSourceConfig::from_dir(dir)
                    .with_context(|| format!("detecting SPIFFE SVID layout in '{dir}'"))?;
                if let Some(ref cert) = settings.tls_cert_path {
                    src.cert_path = PathBuf::from(cert);
                }
                if let Some(ref key) = settings.tls_key_path {
                    src.key_path = PathBuf::from(key);
                }
                if let Some(ref bundle) = settings.spiffe_bundle_path {
                    src.bundle_path = PathBuf::from(bundle);
                }
                src
            }
        };

        let creds =
            SpiffeCredentials::load(src).context("loading SPIFFE X.509-SVID credentials")?;
        let mut tls_cfg = creds
            .server_tls_config(
                settings.spiffe_trust_domains.clone(),
                settings.mode == AuthMode::Strict,
            )
            .context("building SPIFFE mTLS ServerConfig")?;
        tls_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        return Ok(Some(TlsServerMaterial {
            tls_config: Arc::new(tls_cfg),
            spiffe: Some(creds),
        }));
    }

    match (&settings.tls_cert_path, &settings.tls_key_path) {
        (Some(cert_path), Some(key_path)) => {
            let tls_cfg = build_plain_tls_config(Path::new(cert_path), Path::new(key_path))?;
            Ok(Some(TlsServerMaterial {
                tls_config: Arc::new(tls_cfg),
                spiffe: None,
            }))
        }
        (Some(_), None) | (None, Some(_)) => {
            anyhow::bail!(
                "SYNAPSE_TLS_CERT_PATH and SYNAPSE_TLS_KEY_PATH must both be set when configuring plain TLS"
            );
        }
        (None, None) => Ok(None),
    }
}

fn build_plain_tls_config(
    cert_path: &Path,
    key_path: &Path,
) -> anyhow::Result<rustls::ServerConfig> {
    let cert_pem = std::fs::read(cert_path)
        .with_context(|| format!("reading TLS cert PEM '{}'", cert_path.display()))?;
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_pem.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parsing TLS cert PEM '{}'", cert_path.display()))?;
    if certs.is_empty() {
        anyhow::bail!(
            "TLS cert PEM '{}' contains no certificates",
            cert_path.display()
        );
    }

    let key_pem = std::fs::read(key_path)
        .with_context(|| format!("reading TLS key PEM '{}'", key_path.display()))?;
    let private_key = rustls_pemfile::private_key(&mut key_pem.as_slice())
        .with_context(|| format!("parsing TLS key PEM '{}'", key_path.display()))?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "TLS key PEM '{}' contains no private key",
                key_path.display()
            )
        })?;

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("configuring TLS protocol versions")?
        .with_no_client_auth()
        .with_single_cert(certs, private_key)
        .context("building plain TLS ServerConfig")?;
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(cfg)
}

struct WatcherAbortGuard(Option<tokio::task::JoinHandle<()>>);

impl Drop for WatcherAbortGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

async fn wait_for_watch_shutdown(rx: &mut tokio::sync::watch::Receiver<bool>) {
    if *rx.borrow_and_update() {
        return;
    }
    loop {
        if rx.changed().await.is_err() || *rx.borrow_and_update() {
            return;
        }
    }
}

async fn sleep_or_watch_shutdown(
    delay: Duration,
    rx: &mut tokio::sync::watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        () = wait_for_watch_shutdown(rx) => true,
        () = tokio::time::sleep(delay) => false,
    }
}

/// Serve an [`axum::Router`] over TLS / SPIFFE mTLS (HTTP/1.1 + HTTP/2), injecting
/// [`PeerSpiffeId`] and [`TlsConnectionMarker`] into request extensions for each connection.
pub async fn serve_tls(
    listener: tokio::net::TcpListener,
    tls: impl Into<TlsServerMaterial>,
    app: Router,
) -> anyhow::Result<()> {
    let (_tx, rx) = tokio::sync::watch::channel(false);
    serve_tls_with_drain(listener, tls, app, rx, DEFAULT_TLS_DRAIN_TIMEOUT).await
}

/// Serve an [`axum::Router`] over TLS / SPIFFE mTLS until `shutdown` resolves, then
/// gracefully drain in-flight HTTP/1.1 and HTTP/2 connections.
pub async fn serve_tls_with_shutdown<F>(
    listener: tokio::net::TcpListener,
    tls: impl Into<TlsServerMaterial>,
    app: Router,
    shutdown: F,
) -> anyhow::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let (tx, rx) = tokio::sync::watch::channel(false);
    let _trigger_guard = WatcherAbortGuard(Some(tokio::spawn(async move {
        shutdown.await;
        let _ = tx.send(true);
    })));
    serve_tls_with_drain(listener, tls, app, rx, DEFAULT_TLS_DRAIN_TIMEOUT).await
}

/// Serve an [`axum::Router`] over TLS / SPIFFE mTLS until `shutdown_rx` signals `true`
/// (or its sender drops), draining in-flight HTTP/1.1 keep-alive and HTTP/2 connections
/// via `graceful_shutdown()` bounded by `drain_timeout`.
pub async fn serve_tls_with_drain(
    listener: tokio::net::TcpListener,
    tls: impl Into<TlsServerMaterial>,
    app: Router,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
    drain_timeout: Duration,
) -> anyhow::Result<()> {
    if *shutdown_rx.borrow_and_update() {
        return Ok(());
    }

    let material: TlsServerMaterial = tls.into();
    let _watcher_guard = WatcherAbortGuard(
        material
            .spiffe
            .as_ref()
            .map(|creds| creds.spawn_watcher(SPIFFE_WATCHER_INTERVAL)),
    );
    let acceptor = tokio_rustls::TlsAcceptor::from(material.tls_config);
    let mut connections = tokio::task::JoinSet::new();

    loop {
        let accepted = tokio::select! {
            biased;
            res = shutdown_rx.changed() => {
                if res.is_err() || *shutdown_rx.borrow_and_update() {
                    break;
                }
                continue;
            }
            Some(_) = connections.join_next(), if !connections.is_empty() => {
                continue;
            }
            res = listener.accept() => res,
        };

        let (tcp_stream, peer_addr) = match accepted {
            Ok(pair) => pair,
            Err(err) => {
                tracing::warn!(error = %err, "TCP accept failed on TLS listener");
                if sleep_or_watch_shutdown(Duration::from_millis(20), &mut shutdown_rx).await {
                    break;
                }
                continue;
            }
        };
        let _ = tcp_stream.set_nodelay(true);

        let acceptor = acceptor.clone();
        let app = app.clone();
        let mut conn_shutdown = shutdown_rx.clone();
        connections.spawn(async move {
            let handshake = tokio::select! {
                biased;
                () = wait_for_watch_shutdown(&mut conn_shutdown) => return,
                res = tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(tcp_stream)) => res,
            };

            let tls_stream = match handshake {
                Ok(Ok(stream)) => stream,
                Ok(Err(err)) => {
                    tracing::debug!(peer = %peer_addr, error = %err, "TLS handshake failed");
                    return;
                }
                Err(_) => {
                    tracing::debug!(peer = %peer_addr, "TLS handshake timed out");
                    return;
                }
            };

            let peer_spiffe = tls_stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
                .and_then(|leaf| extract_spiffe_id_from_der(leaf.as_ref()).ok());

            let svc = TlsConnectionService {
                inner: app,
                peer_spiffe,
            };
            let io = TokioIo::new(tls_stream);
            let builder = AutoConnBuilder::new(TokioExecutor::new());
            let conn = builder.serve_connection_with_upgrades(io, TowerToHyperService::new(svc));
            tokio::pin!(conn);

            let result = tokio::select! {
                biased;
                res = conn.as_mut() => res,
                () = wait_for_watch_shutdown(&mut conn_shutdown) => {
                    conn.as_mut().graceful_shutdown();
                    conn.await
                }
            };

            if let Err(err) = result {
                tracing::debug!(
                    peer = %peer_addr,
                    error = %err,
                    "TLS HTTP connection closed with error"
                );
            }
        });
    }

    drop(listener);

    if !connections.is_empty()
        && tokio::time::timeout(drain_timeout, async {
            while connections.join_next().await.is_some() {}
        })
        .await
        .is_err()
    {
        tracing::warn!(
            remaining = connections.len(),
            "TLS drain timeout elapsed; aborting remaining connections"
        );
        connections.abort_all();
    }

    Ok(())
}

#[derive(Clone)]
struct TlsConnectionService {
    inner: Router,
    peer_spiffe: Option<SpiffeId>,
}

impl<B> tower::Service<axum::http::Request<B>> for TlsConnectionService
where
    Router: tower::Service<axum::http::Request<B>>,
{
    type Response = <Router as tower::Service<axum::http::Request<B>>>::Response;
    type Error = <Router as tower::Service<axum::http::Request<B>>>::Error;
    type Future = <Router as tower::Service<axum::http::Request<B>>>::Future;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: axum::http::Request<B>) -> Self::Future {
        req.extensions_mut().insert(TlsConnectionMarker);
        req.extensions_mut().insert(synapse_a2a::A2aHttpsExtension);
        req.extensions_mut()
            .insert(PeerSpiffeId(self.peer_spiffe.clone()));
        self.inner.call(req)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use synapse_identity::{DpopSigner, MintTokenParams};

    #[tokio::test]
    async fn verified_bearer_and_dpop_tokens_populate_request_ctx_scopes() {
        let settings = IdentitySettings {
            mode: AuthMode::Strict,
            public_url: Some("https://gateway.acme.internal".into()),
            sts_ephemeral_key: true,
            ..IdentitySettings::default()
        };
        let auth = GatewayAuth::from_settings(&settings, GatewayMetrics::noop()).unwrap();
        let signer = auth.sts_signer().unwrap();

        let (bearer_token, _) = signer
            .mint_access_token(&MintTokenParams {
                sub: "alice@acme.com".into(),
                aud: None,
                tenant: Some("acme".into()),
                scopes: vec!["mcp:erp:read".into(), "a2a:invoke".into()],
                agent_id: Some("spiffe://prod.acme/ns/fin/sa/bot".into()),
                cnf_jkt: None,
                ttl_secs: 300,
            })
            .unwrap();

        let mut bearer_headers = HeaderMap::new();
        bearer_headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {bearer_token}")).unwrap(),
        );
        let uri: Uri = "/mcp/erp".parse().unwrap();
        let ext = Extensions::new();
        let bearer_ctx = auth
            .resolve_authenticated_ctx(&Method::POST, &uri, &bearer_headers, &ext)
            .await
            .unwrap();
        assert_eq!(bearer_ctx.user.as_deref(), Some("alice@acme.com"));
        assert_eq!(bearer_ctx.tenant.as_deref(), Some("acme"));
        assert_eq!(
            bearer_ctx.agent_id.as_deref(),
            Some("spiffe://prod.acme/ns/fin/sa/bot")
        );
        assert_eq!(bearer_ctx.scopes, vec!["mcp:erp:read", "a2a:invoke"]);

        let dpop_signer = DpopSigner::generate().unwrap();
        let (dpop_token, _) = signer
            .mint_access_token(&MintTokenParams {
                sub: "bob@acme.com".into(),
                aud: None,
                tenant: Some("acme".into()),
                scopes: vec!["mcp:github:write".into()],
                agent_id: Some("spiffe://prod.acme/ns/eng/sa/coder".into()),
                cnf_jkt: Some(dpop_signer.jkt().to_string()),
                ttl_secs: 300,
            })
            .unwrap();
        let proof = dpop_signer
            .sign_proof(
                "POST",
                "https://gateway.acme.internal/mcp/github",
                Some(&dpop_token),
            )
            .unwrap();
        let mut dpop_headers = HeaderMap::new();
        dpop_headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("DPoP {dpop_token}")).unwrap(),
        );
        dpop_headers.insert("dpop", HeaderValue::from_str(&proof).unwrap());
        let dpop_uri: Uri = "/mcp/github".parse().unwrap();
        let dpop_ctx = auth
            .resolve_authenticated_ctx(&Method::POST, &dpop_uri, &dpop_headers, &ext)
            .await
            .unwrap();
        assert_eq!(dpop_ctx.scopes, vec!["mcp:github:write"]);
    }

    /// `GatewayAuth::from_settings` must itself wire `rejected_audience_prefixes`
    /// into the gateway's own request-authenticating verifier (not merely
    /// something a test replicates in isolation): a token this same signer
    /// minted with a push-shaped `aud` (`tasks/push.rs`'s
    /// `PUSH_JWT_AUDIENCE_PREFIX`) must be refused by
    /// `resolve_authenticated_ctx` even though `required_audience` is left
    /// unset — the exact STS-only, no-explicit-audience deployment shape
    /// the gap was found in.
    #[tokio::test]
    async fn resolve_authenticated_ctx_refuses_a_push_shaped_audience() {
        let settings = IdentitySettings {
            mode: AuthMode::Strict,
            public_url: Some("https://gateway.acme.internal".into()),
            sts_ephemeral_key: true,
            ..IdentitySettings::default()
        };
        let auth = GatewayAuth::from_settings(&settings, GatewayMetrics::noop()).unwrap();
        let signer = auth.sts_signer().unwrap();

        let (push_shaped_token, _) = signer
            .mint_access_token(&MintTokenParams {
                sub: "task:some-task-id".into(),
                aud: Some(format!(
                    "{PUSH_JWT_AUDIENCE_PREFIX}https://partner.example.com"
                )),
                tenant: None,
                scopes: vec!["push".into()],
                agent_id: None,
                cnf_jkt: None,
                ttl_secs: 300,
            })
            .unwrap();

        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {push_shaped_token}")).unwrap(),
        );
        let uri: Uri = "/v1/chat/completions".parse().unwrap();
        let ext = Extensions::new();
        let err = auth
            .resolve_authenticated_ctx(&Method::POST, &uri, &headers, &ext)
            .await
            .expect_err("a push-shaped audience must never authenticate a general request");
        assert!(
            matches!(err, GatewayError::Unauthorized { .. }),
            "unexpected error: {err:?}"
        );

        // An ordinary token (no push-shaped audience) from the very same
        // signer must still authenticate normally — this is additive, not
        // a new general restriction.
        let (ordinary_token, _) = signer
            .mint_access_token(&MintTokenParams {
                sub: "alice@acme.com".into(),
                aud: None,
                tenant: Some("acme".into()),
                scopes: vec!["a2a:invoke".into()],
                agent_id: None,
                cnf_jkt: None,
                ttl_secs: 300,
            })
            .unwrap();
        let mut ordinary_headers = HeaderMap::new();
        ordinary_headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {ordinary_token}")).unwrap(),
        );
        let ctx = auth
            .resolve_authenticated_ctx(&Method::POST, &uri, &ordinary_headers, &ext)
            .await
            .unwrap();
        assert_eq!(ctx.user.as_deref(), Some("alice@acme.com"));
    }

    #[tokio::test]
    async fn disabled_and_unauthenticated_permissive_requests_leave_scopes_empty() {
        let mut spoof_headers = HeaderMap::new();
        spoof_headers.insert("x-synapse-tenant", HeaderValue::from_static("acme"));
        spoof_headers.insert("x-synapse-user", HeaderValue::from_static("mallory"));
        spoof_headers.insert(
            "x-synapse-scopes",
            HeaderValue::from_static("mcp:erp:admin"),
        );
        spoof_headers.insert("scope", HeaderValue::from_static("mcp:erp:admin"));
        let uri: Uri = "/mcp/erp".parse().unwrap();
        let ext = Extensions::new();

        let disabled_ctx = GatewayAuth::disabled()
            .resolve_authenticated_ctx(&Method::POST, &uri, &spoof_headers, &ext)
            .await
            .unwrap();
        assert!(disabled_ctx.scopes.is_empty());

        let permissive = GatewayAuth::from_settings(
            &IdentitySettings {
                mode: AuthMode::Permissive,
                sts_ephemeral_key: true,
                ..IdentitySettings::default()
            },
            GatewayMetrics::noop(),
        )
        .unwrap();
        let perm_ctx = permissive
            .resolve_authenticated_ctx(&Method::POST, &uri, &spoof_headers, &ext)
            .await
            .unwrap();
        assert!(perm_ctx.scopes.is_empty());
    }
}
