//! Gateway error type → OpenAI-shaped JSON + HTTP status.

#[cfg(feature = "server")]
use axum::http::StatusCode;
#[cfg(feature = "server")]
use axum::response::{IntoResponse, Response};
#[cfg(feature = "server")]
use axum::Json;
#[cfg(feature = "server")]
use serde_json::json;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum GatewayError {
    #[error("unknown model alias '{0}'")]
    UnknownModel(String),
    #[error("native feature '{feature}' is not available on route '{route}'")]
    NativeFeatureUnsupported { feature: String, route: String },
    #[error("invalid request: {0}")]
    BadRequest(String),
    #[error("all legs of route '{route}' failed")]
    AllLegsFailed {
        route: String,
        failures: Vec<LegFailure>,
    },
    #[error("all providers for route '{0}' are unavailable")]
    AllCircuitsOpen(String),
    #[error("upstream timed out")]
    UpstreamTimeout,
    #[error("upstream error {status}: {body}")]
    Upstream { status: u16, body: String },
    #[error("request blocked by content policy '{policy}'")]
    ContentBlocked {
        policy: String,
        scanners: Vec<String>,
        /// Pattern ids of the blocking matches; never the matched text.
        patterns: Vec<String>,
    },
    #[error("guard classifier for policy '{policy}' is unavailable")]
    GuardUnavailable { policy: String },
    #[error("service extension '{extension}' is unavailable")]
    ExtensionUnavailable { extension: String },
    #[error("session belongs to harness '{expected}', cannot switch to '{requested}'")]
    HarnessMismatch { expected: String, requested: String },
    #[error("session '{0}' already has an in-flight turn")]
    SessionBusy(String),
    #[error("model unavailable: {0}")]
    ModelUnavailable(String),
    #[error("harness unavailable: {0}")]
    HarnessUnavailable(String),
    #[error("unauthorized: {message}")]
    Unauthorized {
        message: String,
        www_authenticate: &'static str,
    },
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("{message}")]
    RateLimited {
        policy: String,
        dimension: &'static str,
        retry_after_secs: u64,
        is_budget: bool,
        message: String,
    },
    /// A gateway-owned lookup (today: `tasks/pushNotificationConfig/*`,
    /// Task 8) named a task id Synapse has no record of. Distinct from the
    /// unknown-id pass-through rule `tasks/get`/`message/send` use: those
    /// forward upstream because the agent may still know the id, but push
    /// config is gateway-owned state with nothing upstream to forward to —
    /// a missing record here is a genuine not-found.
    #[error("task '{0}' not found")]
    TaskNotFound(String),

    /// A durable append to a task's event log failed while persisting an SSE
    /// frame ahead of forwarding it (spec §5.4, Task 10). Surfaced only in
    /// `TasksMode::Broker`: there, `EventLog::append_then_forward` must fail
    /// the stream rather than let a client observe a frame the store never
    /// durably recorded, so this error terminates it with JSON-RPC `-32002`
    /// and the underlying task is marked `degraded`. `TasksMode::Mirror`
    /// never produces this variant — a failed append there drops and counts
    /// (`synapse_a2a_task_writes_dropped_total`) instead, since Mirror
    /// promises no replay.
    #[error("failed to persist event log entry for task '{task_id}': {reason}")]
    TaskLogAppendFailed { task_id: String, reason: String },
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct LegFailure {
    pub provider: String,
    pub model: String,
    pub message: String,
}

impl GatewayError {
    #[cfg(feature = "server")]
    pub fn status(&self) -> StatusCode {
        match self {
            GatewayError::UnknownModel(_) => StatusCode::NOT_FOUND,
            GatewayError::NativeFeatureUnsupported { .. } | GatewayError::BadRequest(_) => {
                StatusCode::BAD_REQUEST
            }
            GatewayError::AllLegsFailed { .. } | GatewayError::Upstream { .. } => {
                StatusCode::BAD_GATEWAY
            }
            GatewayError::AllCircuitsOpen(_) => StatusCode::SERVICE_UNAVAILABLE,
            GatewayError::UpstreamTimeout => StatusCode::GATEWAY_TIMEOUT,
            GatewayError::ContentBlocked { .. } => StatusCode::BAD_REQUEST,
            GatewayError::GuardUnavailable { .. }
            | GatewayError::ExtensionUnavailable { .. }
            | GatewayError::HarnessUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            GatewayError::HarnessMismatch { .. } | GatewayError::SessionBusy(_) => {
                StatusCode::CONFLICT
            }
            GatewayError::ModelUnavailable(_) => StatusCode::UNPROCESSABLE_ENTITY,
            GatewayError::Unauthorized { .. } => StatusCode::UNAUTHORIZED,
            GatewayError::Forbidden(_) => StatusCode::FORBIDDEN,
            GatewayError::RateLimited { .. } => StatusCode::TOO_MANY_REQUESTS,
            GatewayError::TaskNotFound(_) => StatusCode::NOT_FOUND,
            GatewayError::TaskLogAppendFailed { .. } => StatusCode::SERVICE_UNAVAILABLE,
        }
    }

    #[cfg(feature = "server")]
    pub(crate) fn code(&self) -> &'static str {
        match self {
            GatewayError::UnknownModel(_) => "model_not_found",
            GatewayError::NativeFeatureUnsupported { .. } => "native_feature_unsupported",
            GatewayError::BadRequest(_) => "invalid_request_error",
            GatewayError::AllLegsFailed { .. } => "all_legs_failed",
            GatewayError::AllCircuitsOpen(_) => "circuit_open",
            GatewayError::UpstreamTimeout => "upstream_timeout",
            GatewayError::Upstream { .. } => "upstream_error",
            GatewayError::ContentBlocked { .. } => "content_blocked",
            GatewayError::GuardUnavailable { .. } => "guard_unavailable",
            GatewayError::ExtensionUnavailable { .. } => "extension_unavailable",
            GatewayError::HarnessMismatch { .. } => "harness_mismatch",
            GatewayError::SessionBusy(_) => "session_busy",
            GatewayError::ModelUnavailable(_) => "model_unavailable",
            GatewayError::HarnessUnavailable(_) => "harness_unavailable",
            GatewayError::Unauthorized { .. } => "unauthorized",
            GatewayError::Forbidden(_) => "forbidden",
            GatewayError::RateLimited { is_budget, .. } => {
                if *is_budget {
                    "insufficient_quota"
                } else {
                    "rate_limit_exceeded"
                }
            }
            GatewayError::TaskNotFound(_) => "task_not_found",
            GatewayError::TaskLogAppendFailed { .. } => "task_log_append_failed",
        }
    }
}

#[cfg(feature = "server")]
impl IntoResponse for GatewayError {
    fn into_response(self) -> Response {
        let mut error = json!({
            "type": self.code(),
            "message": self.to_string(),
            "code": self.code(),
        });
        let legs_attempted = if let GatewayError::AllLegsFailed { failures, .. } = &self {
            error["failures"] = json!(failures);
            error["legs_attempted"] = json!(failures.len());
            Some(failures.len())
        } else {
            None
        };
        if let GatewayError::ContentBlocked {
            policy,
            scanners,
            patterns,
        } = &self
        {
            error["type"] = json!("content_policy_violation");
            error["message"] = json!(format!(
                "Request blocked by content policy '{policy}' (scanners: {})",
                scanners.join(", ")
            ));
            error["scanners"] = json!(scanners);
            error["patterns"] = json!(patterns);
        }
        let www_authenticate = match &self {
            GatewayError::Unauthorized {
                www_authenticate, ..
            } if !www_authenticate.is_empty() => Some(*www_authenticate),
            _ => None,
        };
        let rate_limit_headers = match &self {
            GatewayError::RateLimited {
                policy,
                retry_after_secs,
                ..
            } => Some((policy.clone(), (*retry_after_secs).max(1))),
            _ => None,
        };
        let mut resp = (self.status(), Json(json!({ "error": error }))).into_response();
        if let Some(www) = www_authenticate {
            resp.headers_mut().insert(
                axum::http::header::WWW_AUTHENTICATE,
                axum::http::HeaderValue::from_static(www),
            );
        }
        if let Some((policy, retry_after)) = rate_limit_headers {
            if let Ok(val) = axum::http::HeaderValue::from_str(&retry_after.to_string()) {
                resp.headers_mut()
                    .insert(axum::http::header::RETRY_AFTER, val);
            }
            if let Ok(val) = axum::http::HeaderValue::from_str(&policy) {
                resp.headers_mut().insert("x-synapse-quota-policy", val);
            }
        }
        if let Some(count) = legs_attempted {
            if let Ok(val) = axum::http::HeaderValue::from_str(&count.to_string()) {
                resp.headers_mut().insert("x-synapse-legs-attempted", val);
            }
            resp.headers_mut().insert(
                "x-synapse-routing-degraded",
                axum::http::HeaderValue::from_static("all_legs_failed"),
            );
        }
        resp
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    #[test]
    fn content_blocked_is_bad_request_with_named_scanners() {
        let e = GatewayError::ContentBlocked {
            policy: "strict".into(),
            scanners: vec!["secrets".into(), "role_override".into()],
            patterns: vec!["aws_access_key".into()],
        };
        assert_eq!(e.status(), StatusCode::BAD_REQUEST);
        assert_eq!(e.code(), "content_blocked");
        let msg = e.to_string();
        assert!(msg.contains("strict"), "message names the policy: {msg}");
    }

    #[tokio::test]
    async fn content_blocked_body_names_the_patterns() {
        use http_body_util::BodyExt;
        let e = GatewayError::ContentBlocked {
            policy: "strict".into(),
            scanners: vec!["secrets".into()],
            patterns: vec!["aws_access_key".into()],
        };
        let bytes = e
            .into_response()
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["patterns"], json!(["aws_access_key"]));
    }

    #[tokio::test]
    async fn all_legs_failed_stamps_attempt_headers_and_body_count() {
        use http_body_util::BodyExt;
        let e = GatewayError::AllLegsFailed {
            route: "tiered".into(),
            failures: vec![
                LegFailure {
                    provider: "vertex".into(),
                    model: "gemini-3-flash".into(),
                    message: "503".into(),
                },
                LegFailure {
                    provider: "vertex".into(),
                    model: "gemini-3-pro".into(),
                    message: "503".into(),
                },
            ],
        };
        let resp = e.into_response();
        assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(resp.headers()["x-synapse-legs-attempted"], "2");
        assert_eq!(
            resp.headers()["x-synapse-routing-degraded"],
            "all_legs_failed"
        );
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["code"], "all_legs_failed");
        assert_eq!(body["error"]["legs_attempted"], 2);
    }

    #[test]
    fn uhp_error_variants_map_to_spec_status_codes_and_error_codes() {
        assert_eq!(
            GatewayError::HarnessMismatch {
                expected: "chrn_a".into(),
                requested: "chrn_b".into()
            }
            .status(),
            StatusCode::CONFLICT
        );
        assert_eq!(
            GatewayError::HarnessMismatch {
                expected: "chrn_a".into(),
                requested: "chrn_b".into()
            }
            .code(),
            "harness_mismatch"
        );
        assert_eq!(
            GatewayError::SessionBusy("hsess_1".into()).status(),
            StatusCode::CONFLICT
        );
        assert_eq!(
            GatewayError::ModelUnavailable("no compatible cell".into()).status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert_eq!(
            GatewayError::HarnessUnavailable("all bases failed".into()).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[tokio::test]
    async fn unauthorized_and_forbidden_attach_status_code_and_www_authenticate() {
        use http_body_util::BodyExt;

        let unauth = GatewayError::Unauthorized {
            message: "invalid access token".into(),
            www_authenticate: r#"DPoP error="invalid_token", algs="ES256""#,
        };
        let resp = unauth.into_response();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            resp.headers()[axum::http::header::WWW_AUTHENTICATE],
            r#"DPoP error="invalid_token", algs="ES256""#
        );
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["code"], "unauthorized");

        let forbidden = GatewayError::Forbidden("mTLS SPIFFE ID mismatch".into());
        let resp = forbidden.into_response();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["code"], "forbidden");
    }

    #[tokio::test]
    async fn extension_unavailable_maps_to_503_service_unavailable() {
        use http_body_util::BodyExt;

        let err = GatewayError::ExtensionUnavailable {
            extension: "opa-policy".into(),
        };
        assert_eq!(err.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(err.code(), "extension_unavailable");
        assert_eq!(
            err.to_string(),
            "service extension 'opa-policy' is unavailable"
        );
        let resp = err.into_response();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["code"], "extension_unavailable");
        assert_eq!(body["error"]["type"], "extension_unavailable");
        assert_eq!(
            body["error"]["message"],
            "service extension 'opa-policy' is unavailable"
        );
    }

    #[tokio::test]
    async fn rate_limited_maps_to_429_with_headers_and_distinguishes_budget_vs_rate() {
        use http_body_util::BodyExt;

        let rpm_err = GatewayError::RateLimited {
            policy: "tenant-standard".into(),
            dimension: "rpm",
            retry_after_secs: 7,
            is_budget: false,
            message: "rate limit exceeded on quota policy 'tenant-standard'".into(),
        };
        assert_eq!(rpm_err.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(rpm_err.code(), "rate_limit_exceeded");
        let resp = rpm_err.into_response();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(resp.headers()[axum::http::header::RETRY_AFTER], "7");
        assert_eq!(resp.headers()["x-synapse-quota-policy"], "tenant-standard");
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["type"], "rate_limit_exceeded");
        assert_eq!(body["error"]["code"], "rate_limit_exceeded");
        assert_eq!(
            body["error"]["message"],
            "rate limit exceeded on quota policy 'tenant-standard'"
        );

        let budget_err = GatewayError::RateLimited {
            policy: "daily-cap".into(),
            dimension: "daily_usd",
            retry_after_secs: 1440,
            is_budget: true,
            message: "quota exceeded on policy 'daily-cap': daily USD budget exhausted".into(),
        };
        assert_eq!(budget_err.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(budget_err.code(), "insufficient_quota");
        let resp = budget_err.into_response();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(resp.headers()[axum::http::header::RETRY_AFTER], "1440");
        assert_eq!(resp.headers()["x-synapse-quota-policy"], "daily-cap");
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["type"], "insufficient_quota");
        assert_eq!(body["error"]["code"], "insufficient_quota");
    }
}
