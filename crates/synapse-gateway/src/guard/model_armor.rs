//! Google Cloud Model Armor v1 REST adapter (`:sanitizeUserPrompt` and
//! `:sanitizeModelResponse`).

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use serde_json::{json, Map, Value};

use crate::providers::vertex_auth::VertexAuth;

use super::policy::{ModelArmorConfig, ModelArmorDirection, OnError, SdpAction};

const MIN_TIMEOUT_MS: u64 = 1;
const MAX_TIMEOUT_MS: u64 = 60_000;
const MIN_STREAM_CHUNK_CHARS: usize = 64;
const MAX_MODEL_ARMOR_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
const MAX_FILTER_NESTING_DEPTH: usize = 3;

/// Parsed verdict returned by one Model Armor v1 sanitization call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelArmorRawResult {
    /// Sorted, deduplicated `model_armor.<category>` identifiers for matched filters.
    pub matched_filters: Vec<String>,
    /// De-identified text from `sdpFilterResult.deidentifyResult.data.text`, when present.
    pub sdp_deidentified: Option<String>,
}

/// Failure category and optional HTTP status when a Model Armor call fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModelArmorFailure {
    pub kind: &'static str,
    pub status: Option<u16>,
}

pub(crate) enum ParsedTemplate<'a> {
    Full {
        project: &'a str,
        location: &'a str,
        template_id: &'a str,
    },
    Short {
        template_id: &'a str,
    },
}

/// Pre-configured Google Cloud Model Armor v1 client for a single guardrail policy.
#[derive(Clone)]
pub struct ModelArmor {
    policy: String,
    prompt_url: String,
    response_url: String,
    direction: ModelArmorDirection,
    sdp_action: SdpAction,
    on_error: OnError,
    stream_chunk_chars: usize,
    auth: Arc<VertexAuth>,
    client: reqwest::Client,
}

impl std::fmt::Debug for ModelArmor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModelArmor")
            .field("policy", &self.policy)
            .field("prompt_url", &self.prompt_url)
            .field("response_url", &self.response_url)
            .field("direction", &self.direction)
            .field("sdp_action", &self.sdp_action)
            .field("on_error", &self.on_error)
            .field("stream_chunk_chars", &self.stream_chunk_chars)
            .finish_non_exhaustive()
    }
}

impl ModelArmor {
    pub fn new(
        policy_name: &str,
        cfg: &ModelArmorConfig,
        auth: Arc<VertexAuth>,
        default_project: Option<&str>,
        default_location: Option<&str>,
    ) -> anyhow::Result<Self> {
        let parsed = check_model_armor_config(policy_name, cfg)?;
        let (project, location, template_id) = match parsed {
            ParsedTemplate::Full {
                project,
                location,
                template_id,
            } => (project, location, template_id),
            ParsedTemplate::Short { template_id } => {
                let project = cfg
                    .project
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .or_else(|| default_project.map(str::trim).filter(|s| !s.is_empty()))
                    .with_context(|| {
                        format!(
                            "policy '{policy_name}': model_armor requires 'project' (or VERTEX_PROJECT_ID / VERTEX_PROJECT) when template '{template_id}' is not a full resource name"
                        )
                    })?;
                anyhow::ensure!(
                    is_valid_gcp_project(project),
                    "policy '{policy_name}': invalid model_armor project '{project}'"
                );

                let location = cfg
                    .location
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .or_else(|| default_location.map(str::trim).filter(|s| !s.is_empty()))
                    .with_context(|| {
                        format!(
                            "policy '{policy_name}': model_armor requires a regional 'location' (or regional VERTEX_LOCATION != 'global') when template '{template_id}' is not a full resource name"
                        )
                    })?;
                anyhow::ensure!(
                    !location.eq_ignore_ascii_case("global"),
                    "policy '{policy_name}': model_armor location cannot be 'global' (Google Cloud Model Armor templates are regional)"
                );
                anyhow::ensure!(
                    is_valid_resource_segment(location),
                    "policy '{policy_name}': invalid model_armor location '{location}'"
                );

                (project, location, template_id)
            }
        };

        let base_endpoint = match &cfg.endpoint {
            Some(ep) => validate_endpoint_url(ep)
                .map_err(|e| {
                    anyhow::anyhow!("policy '{policy_name}': invalid model_armor.endpoint: {e}")
                })?
                .trim_end_matches('/')
                .to_string(),
            None => format!("https://modelarmor.{location}.rep.googleapis.com"),
        };

        let resource_base = format!(
            "{base_endpoint}/v1/projects/{project}/locations/{location}/templates/{template_id}"
        );
        let prompt_url = format!("{resource_base}:sanitizeUserPrompt");
        let response_url = format!("{resource_base}:sanitizeModelResponse");

        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_millis(cfg.timeout_ms))
            .build()
            .with_context(|| format!("policy '{policy_name}': building Model Armor HTTP client"))?;

        Ok(Self {
            policy: policy_name.to_string(),
            prompt_url,
            response_url,
            direction: cfg.direction,
            sdp_action: cfg.sdp_action,
            on_error: cfg.on_error,
            stream_chunk_chars: cfg.stream_chunk_chars,
            auth,
            client,
        })
    }

    pub fn direction(&self) -> ModelArmorDirection {
        self.direction
    }

    pub fn sdp_action(&self) -> SdpAction {
        self.sdp_action
    }

    pub fn on_error(&self) -> OnError {
        self.on_error
    }

    pub fn stream_chunk_chars(&self) -> usize {
        self.stream_chunk_chars
    }

    pub async fn sanitize_input(
        &self,
        text: &str,
    ) -> Result<ModelArmorRawResult, ModelArmorFailure> {
        self.sanitize(
            "input",
            &self.prompt_url,
            json!({ "userPromptData": { "text": text } }),
        )
        .await
    }

    pub async fn sanitize_output(
        &self,
        text: &str,
    ) -> Result<ModelArmorRawResult, ModelArmorFailure> {
        self.sanitize(
            "output",
            &self.response_url,
            json!({ "modelResponseData": { "text": text } }),
        )
        .await
    }

    async fn sanitize(
        &self,
        direction: &'static str,
        url: &str,
        payload: Value,
    ) -> Result<ModelArmorRawResult, ModelArmorFailure> {
        let child = crate::trace_ctx::start_child_span(
            "synapse.guard.model_armor",
            opentelemetry::trace::SpanKind::Client,
            vec![
                opentelemetry::KeyValue::new("synapse.policy", self.policy.clone()),
                opentelemetry::KeyValue::new("synapse.direction", direction),
            ],
        );
        let (mut ma_span, res) = match child {
            Some((span, scope)) => {
                let r = crate::trace_ctx::with_trace_scope(
                    scope,
                    self.sanitize_http(direction, url, payload),
                )
                .await;
                (Some(span), r)
            }
            None => (None, self.sanitize_http(direction, url, payload).await),
        };

        if let Some(ref mut span) = ma_span {
            match &res {
                Ok(raw) => {
                    let outcome = if raw.matched_filters.is_empty() {
                        "pass"
                    } else if raw.matched_filters.len() == 1
                        && raw.matched_filters[0] == "model_armor.sdp"
                        && self.sdp_action == SdpAction::Mask
                        && raw.sdp_deidentified.is_some()
                    {
                        "masked"
                    } else {
                        "match"
                    };
                    span.set_attribute(opentelemetry::KeyValue::new("synapse.outcome", outcome));
                    span.finish_ok();
                }
                Err(f) => {
                    span.set_attribute(opentelemetry::KeyValue::new("synapse.outcome", "error"));
                    span.finish_err(f.kind);
                }
            }
        }

        res
    }

    async fn sanitize_http(
        &self,
        direction: &'static str,
        url: &str,
        payload: Value,
    ) -> Result<ModelArmorRawResult, ModelArmorFailure> {
        let token = match self.auth.token().await {
            Ok(t) => t,
            Err(_) => {
                let f = ModelArmorFailure {
                    kind: "auth",
                    status: None,
                };
                self.warn_failure(direction, f);
                return Err(f);
            }
        };

        let mut trace_headers = reqwest::header::HeaderMap::new();
        crate::trace_ctx::inject_current_trace_headers(&mut trace_headers);

        let resp = match self
            .client
            .post(url)
            .bearer_auth(token)
            .headers(trace_headers)
            .json(&payload)
            .send()
            .await
        {
            Ok(r) => r,
            Err(err) => {
                let kind = if err.is_timeout() {
                    "timeout"
                } else if err.is_connect() {
                    "connect"
                } else {
                    "transport"
                };
                let f = ModelArmorFailure { kind, status: None };
                self.warn_failure(direction, f);
                return Err(f);
            }
        };

        let status = resp.status();
        if !status.is_success() {
            let f = ModelArmorFailure {
                kind: "http_status",
                status: Some(status.as_u16()),
            };
            self.warn_failure(direction, f);
            return Err(f);
        }

        let body = match read_body_capped(resp, MAX_MODEL_ARMOR_RESPONSE_BYTES).await {
            Ok(b) => b,
            Err(kind) => {
                let f = ModelArmorFailure {
                    kind,
                    status: Some(status.as_u16()),
                };
                self.warn_failure(direction, f);
                return Err(f);
            }
        };

        match parse_sanitization_response(&body) {
            Ok(res) => Ok(res),
            Err(kind) => {
                let f = ModelArmorFailure {
                    kind,
                    status: Some(status.as_u16()),
                };
                self.warn_failure(direction, f);
                Err(f)
            }
        }
    }

    fn warn_failure(&self, direction: &'static str, f: ModelArmorFailure) {
        tracing::warn!(
            target: "synapse::guard",
            policy = %self.policy,
            direction,
            error.kind = f.kind,
            http.status = f.status,
            "model armor call failed"
        );
    }
}

/// Static validation of `[guardrails.<name>.model_armor]` without requiring
/// runtime GCP environment variables or ADC credentials.
pub(crate) fn check_model_armor_config<'a>(
    policy_name: &str,
    cfg: &'a ModelArmorConfig,
) -> anyhow::Result<ParsedTemplate<'a>> {
    anyhow::ensure!(
        (MIN_TIMEOUT_MS..=MAX_TIMEOUT_MS).contains(&cfg.timeout_ms),
        "policy '{policy_name}': model_armor.timeout_ms must be within {MIN_TIMEOUT_MS}..={MAX_TIMEOUT_MS}, got {}",
        cfg.timeout_ms
    );
    anyhow::ensure!(
        cfg.stream_chunk_chars >= MIN_STREAM_CHUNK_CHARS,
        "policy '{policy_name}': model_armor.stream_chunk_chars must be at least {MIN_STREAM_CHUNK_CHARS}, got {}",
        cfg.stream_chunk_chars
    );

    let template = cfg.template.trim();
    anyhow::ensure!(
        !template.is_empty(),
        "policy '{policy_name}': model_armor.template must not be empty"
    );

    let parsed = if template.contains('/') {
        let parts: Vec<&str> = template.split('/').collect();
        if parts.len() != 6
            || parts[0] != "projects"
            || parts[2] != "locations"
            || parts[4] != "templates"
        {
            anyhow::bail!(
                "policy '{policy_name}': model_armor.template '{template}' must be a short template ID or 'projects/<project>/locations/<location>/templates/<template>'"
            );
        }
        let (proj, loc, tmpl) = (parts[1], parts[3], parts[5]);
        anyhow::ensure!(
            is_valid_gcp_project(proj),
            "policy '{policy_name}': invalid project '{proj}' in model_armor.template"
        );
        anyhow::ensure!(
            is_valid_resource_segment(loc),
            "policy '{policy_name}': invalid location '{loc}' in model_armor.template"
        );
        anyhow::ensure!(
            !loc.eq_ignore_ascii_case("global"),
            "policy '{policy_name}': model_armor location cannot be 'global' (Google Cloud Model Armor templates are regional)"
        );
        anyhow::ensure!(
            is_valid_resource_segment(tmpl),
            "policy '{policy_name}': invalid template ID '{tmpl}' in model_armor.template"
        );

        if let Some(raw_proj) = &cfg.project {
            let cfg_proj = raw_proj.trim();
            anyhow::ensure!(
                !cfg_proj.is_empty(),
                "policy '{policy_name}': model_armor.project must not be empty"
            );
            anyhow::ensure!(
                cfg_proj == proj,
                "policy '{policy_name}': model_armor.project '{cfg_proj}' conflicts with project '{proj}' in model_armor.template"
            );
        }
        if let Some(raw_loc) = &cfg.location {
            let cfg_loc = raw_loc.trim();
            anyhow::ensure!(
                !cfg_loc.is_empty(),
                "policy '{policy_name}': model_armor.location must not be empty"
            );
            anyhow::ensure!(
                cfg_loc == loc,
                "policy '{policy_name}': model_armor.location '{cfg_loc}' conflicts with location '{loc}' in model_armor.template"
            );
        }

        ParsedTemplate::Full {
            project: proj,
            location: loc,
            template_id: tmpl,
        }
    } else {
        anyhow::ensure!(
            is_valid_resource_segment(template),
            "policy '{policy_name}': invalid model_armor.template '{template}' (expected [A-Za-z0-9._-]+)"
        );
        if let Some(raw_proj) = &cfg.project {
            let proj = raw_proj.trim();
            anyhow::ensure!(
                is_valid_gcp_project(proj),
                "policy '{policy_name}': invalid model_armor.project '{proj}'"
            );
        }
        if let Some(raw_loc) = &cfg.location {
            let loc = raw_loc.trim();
            anyhow::ensure!(
                is_valid_resource_segment(loc),
                "policy '{policy_name}': invalid model_armor.location '{loc}'"
            );
            anyhow::ensure!(
                !loc.eq_ignore_ascii_case("global"),
                "policy '{policy_name}': model_armor.location cannot be 'global' (Google Cloud Model Armor templates are regional)"
            );
        }

        ParsedTemplate::Short {
            template_id: template,
        }
    };

    if let Some(ep) = &cfg.endpoint {
        validate_endpoint_url(ep).map_err(|e| {
            anyhow::anyhow!("policy '{policy_name}': invalid model_armor.endpoint: {e}")
        })?;
    }

    Ok(parsed)
}

fn is_valid_gcp_project(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

fn is_valid_resource_segment(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn validate_endpoint_url(raw: &str) -> anyhow::Result<String> {
    anyhow::ensure!(
        !raw.chars().any(|c| c.is_control() && c != '\t'),
        "endpoint url must not contain control characters"
    );
    let raw = raw.trim();
    anyhow::ensure!(!raw.is_empty(), "endpoint url must not be empty");
    anyhow::ensure!(
        !raw.chars().any(|c| c.is_whitespace() || c.is_control()),
        "endpoint url must not contain whitespace or control characters"
    );
    anyhow::ensure!(
        !raw.contains(['#', '\\']),
        "endpoint url must not contain fragment or backslash"
    );

    let (canonical_scheme, after_scheme) =
        if raw.len() >= 8 && raw.as_bytes()[..8].eq_ignore_ascii_case(b"https://") {
            ("https://", raw.get(8..).unwrap_or_default())
        } else if raw.len() >= 7 && raw.as_bytes()[..7].eq_ignore_ascii_case(b"http://") {
            ("http://", raw.get(7..).unwrap_or_default())
        } else {
            anyhow::bail!("endpoint url must use http:// or https:// scheme");
        };

    anyhow::ensure!(
        !after_scheme.is_empty() && !after_scheme.starts_with(['/', '?', '#']),
        "endpoint url must have a non-empty host"
    );
    let authority_part = after_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default();
    anyhow::ensure!(
        !authority_part.contains('@'),
        "endpoint url must not contain userinfo"
    );

    let parsed =
        reqwest::Url::parse(raw).map_err(|e| anyhow::anyhow!("invalid endpoint url: {e}"))?;
    anyhow::ensure!(
        matches!(parsed.scheme(), "http" | "https"),
        "endpoint url must use http:// or https:// scheme"
    );
    anyhow::ensure!(
        parsed.host_str().is_some_and(|h| !h.is_empty()),
        "endpoint url must have a non-empty host"
    );
    anyhow::ensure!(
        parsed.username().is_empty() && parsed.password().is_none(),
        "endpoint url must not contain userinfo"
    );
    anyhow::ensure!(
        parsed.query().is_none(),
        "endpoint url must not contain query parameters"
    );
    anyhow::ensure!(
        parsed.fragment().is_none(),
        "endpoint url must not contain fragment"
    );

    Ok(format!("{canonical_scheme}{after_scheme}"))
}

async fn read_body_capped(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, &'static str> {
    if resp
        .content_length()
        .is_some_and(|len| len > max_bytes as u64)
    {
        return Err("body_too_large");
    }

    let mut buf = Vec::new();
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                if buf.len().saturating_add(chunk.len()) > max_bytes {
                    return Err("body_too_large");
                }
                buf.extend_from_slice(&chunk);
            }
            Ok(None) => return Ok(buf),
            Err(err) => {
                return Err(if err.is_timeout() {
                    "timeout"
                } else {
                    "transport"
                });
            }
        }
    }
}

fn parse_sanitization_response(body: &[u8]) -> Result<ModelArmorRawResult, &'static str> {
    let root: Value = serde_json::from_slice(body).map_err(|_| "malformed_response")?;
    let sanitization = root
        .get("sanitizationResult")
        .and_then(Value::as_object)
        .ok_or("malformed_response")?;

    if sanitization.get("invocationResult").and_then(Value::as_str) == Some("FAILURE") {
        return Err("invocation_failure");
    }

    let mut matched_filters = Vec::new();
    let mut sdp_deidentified = None;

    if let Some(filter_results) = sanitization.get("filterResults").and_then(Value::as_object) {
        let mut keys: Vec<&str> = filter_results.keys().map(String::as_str).collect();
        keys.sort_unstable();

        for key in keys {
            let Some(entry) = filter_results.get(key) else {
                continue;
            };
            let category = normalize_filter_category(key);
            if has_match_found(entry, 0) {
                matched_filters.push(format!("model_armor.{category}"));
            }
            if category == "sdp" && sdp_deidentified.is_none() {
                sdp_deidentified = extract_sdp_deidentified(entry);
            }
        }
    }

    matched_filters.sort_unstable();
    matched_filters.dedup();

    if sanitization.get("filterMatchState").and_then(Value::as_str) == Some("MATCH_FOUND")
        && matched_filters.is_empty()
    {
        matched_filters.push("model_armor.policy".to_string());
    }

    Ok(ModelArmorRawResult {
        matched_filters,
        sdp_deidentified,
    })
}

fn normalize_filter_category(raw_key: &str) -> String {
    let snake = to_snake_case(raw_key);
    match snake.as_str() {
        "rai" => "rai".to_string(),
        "pi_and_jailbreak" => "pi_and_jailbreak".to_string(),
        "sdp" => "sdp".to_string(),
        "malicious_uris" | "malicious_uri" => "malicious_uris".to_string(),
        "csam" => "csam".to_string(),
        "virus_scan" => "virus_scan".to_string(),
        "" => "unknown".to_string(),
        other => other.to_string(),
    }
}

fn to_snake_case(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 4);
    let mut prev_alnum_lower = false;
    for ch in s.chars() {
        if ch.is_ascii_uppercase() {
            if prev_alnum_lower && !out.ends_with('_') {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
            prev_alnum_lower = false;
        } else if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_alnum_lower = true;
        } else if !out.is_empty() && !out.ends_with('_') {
            out.push('_');
            prev_alnum_lower = false;
        }
    }
    while out.ends_with('_') {
        out.pop();
    }
    out
}

fn has_match_found(val: &Value, depth: usize) -> bool {
    let Some(obj) = val.as_object() else {
        return false;
    };
    if obj.get("matchState").and_then(Value::as_str) == Some("MATCH_FOUND") {
        return true;
    }
    if depth >= MAX_FILTER_NESTING_DEPTH {
        return false;
    }
    obj.iter()
        .filter(|(k, _)| k.as_str() != "data")
        .any(|(_, child)| has_match_found(child, depth + 1))
}

fn extract_sdp_deidentified(sdp_entry: &Value) -> Option<String> {
    let obj = sdp_entry.as_object()?;
    let deid = obj
        .get("sdpFilterResult")
        .and_then(Value::as_object)
        .and_then(|s| s.get("deidentifyResult"))
        .and_then(Value::as_object)
        .or_else(|| obj.get("deidentifyResult").and_then(Value::as_object))?;
    deidentified_text_from(deid)
}

fn deidentified_text_from(deid: &Map<String, Value>) -> Option<String> {
    if !matches!(
        deid.get("matchState").and_then(Value::as_str),
        None | Some("MATCH_FOUND")
    ) {
        return None;
    }
    if !deid
        .get("executionState")
        .and_then(Value::as_str)
        .is_none_or(|s| s == "EXECUTION_SUCCESS")
    {
        return None;
    }
    deid.get("data")
        .and_then(Value::as_object)
        .and_then(|d| d.get("text"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use wiremock::matchers::{body_json, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn test_auth(token: &'static str) -> Arc<VertexAuth> {
        Arc::new(VertexAuth::with_fetcher(move || {
            Box::pin(async move { Ok((token.to_string(), Duration::from_secs(3600))) })
        }))
    }

    fn base_cfg(template: &str) -> ModelArmorConfig {
        ModelArmorConfig {
            template: template.to_string(),
            project: None,
            location: None,
            endpoint: None,
            direction: ModelArmorDirection::Both,
            sdp_action: SdpAction::Block,
            on_error: OnError::Allow,
            timeout_ms: 5000,
            stream_chunk_chars: 1024,
        }
    }

    #[test]
    fn resolves_short_and_full_templates_and_rejects_global_or_conflicts() {
        let auth = test_auth("tok-1");

        // Short template with defaults succeeds and builds regional Google Cloud URLs.
        let ma = ModelArmor::new(
            "enterprise",
            &base_cfg("safety-v1"),
            auth.clone(),
            Some("proj-default"),
            Some("us-central1"),
        )
        .unwrap();
        assert_eq!(ma.direction(), ModelArmorDirection::Both);
        assert_eq!(ma.sdp_action(), SdpAction::Block);
        assert_eq!(ma.on_error(), OnError::Allow);
        assert_eq!(ma.stream_chunk_chars(), 1024);
        assert_eq!(
            ma.prompt_url,
            "https://modelarmor.us-central1.rep.googleapis.com/v1/projects/proj-default/locations/us-central1/templates/safety-v1:sanitizeUserPrompt"
        );
        assert_eq!(
            ma.response_url,
            "https://modelarmor.us-central1.rep.googleapis.com/v1/projects/proj-default/locations/us-central1/templates/safety-v1:sanitizeModelResponse"
        );

        // Domain-scoped GCP project in full resource name succeeds without defaults.
        let domain_ma = ModelArmor::new(
            "enterprise",
            &base_cfg("projects/example.com:sec-proj/locations/europe-west4/templates/strict_1"),
            auth.clone(),
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            domain_ma.prompt_url,
            "https://modelarmor.europe-west4.rep.googleapis.com/v1/projects/example.com:sec-proj/locations/europe-west4/templates/strict_1:sanitizeUserPrompt"
        );

        // Missing project or location fails naming policy.
        let missing_proj = ModelArmor::new(
            "ent_pol",
            &base_cfg("t1"),
            auth.clone(),
            None,
            Some("us-central1"),
        )
        .unwrap_err()
        .to_string();
        assert!(
            missing_proj.contains("ent_pol") && missing_proj.contains("project"),
            "{missing_proj}"
        );

        let missing_loc =
            ModelArmor::new("ent_pol", &base_cfg("t1"), auth.clone(), Some("p1"), None)
                .unwrap_err()
                .to_string();
        assert!(
            missing_loc.contains("ent_pol") && missing_loc.contains("location"),
            "{missing_loc}"
        );

        // Global location rejected in default_location, cfg.location, and full template.
        let global_default = ModelArmor::new(
            "ent_pol",
            &base_cfg("t1"),
            auth.clone(),
            Some("p1"),
            Some("GLOBAL"),
        )
        .unwrap_err()
        .to_string();
        assert!(global_default.contains("global"), "{global_default}");

        let global_full = ModelArmor::new(
            "ent_pol",
            &base_cfg("projects/p1/locations/Global/templates/t1"),
            auth.clone(),
            None,
            None,
        )
        .unwrap_err()
        .to_string();
        assert!(global_full.contains("global"), "{global_full}");

        // Conflicting project or location against full template fails.
        let mut conflict_proj = base_cfg("projects/p1/locations/us-central1/templates/t1");
        conflict_proj.project = Some("p2".to_string());
        let err_proj = ModelArmor::new("ent_pol", &conflict_proj, auth.clone(), None, None)
            .unwrap_err()
            .to_string();
        assert!(
            err_proj.contains("ent_pol") && err_proj.contains("p2") && err_proj.contains("p1"),
            "{err_proj}"
        );

        let mut conflict_loc = base_cfg("projects/p1/locations/us-central1/templates/t1");
        conflict_loc.location = Some("us-east1".to_string());
        let err_loc = ModelArmor::new("ent_pol", &conflict_loc, auth, None, None)
            .unwrap_err()
            .to_string();
        assert!(
            err_loc.contains("ent_pol")
                && err_loc.contains("us-east1")
                && err_loc.contains("us-central1"),
            "{err_loc}"
        );
    }

    #[tokio::test]
    async fn sanitize_input_and_output_send_expected_wire_format_and_parse_matches() {
        let server = MockServer::start().await;
        let mut cfg = base_cfg("safety-tmpl");
        cfg.project = Some("my-proj".to_string());
        cfg.location = Some("us-central1".to_string());
        cfg.endpoint = Some(format!("{}/", server.uri()));

        let ma =
            ModelArmor::new("strict", &cfg, test_auth("secret-adc-token"), None, None).unwrap();

        // 1. Input pass (NO_MATCH_FOUND).
        Mock::given(method("POST"))
            .and(path(
                "/v1/projects/my-proj/locations/us-central1/templates/safety-tmpl:sanitizeUserPrompt",
            ))
            .and(header("authorization", "Bearer secret-adc-token"))
            .and(body_json(json!({ "userPromptData": { "text": "hello world" } })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "sanitizationResult": {
                    "filterMatchState": "NO_MATCH_FOUND",
                    "invocationResult": "SUCCESS",
                    "filterResults": {
                        "pi_and_jailbreak": {
                            "piAndJailbreakFilterResult": { "matchState": "NO_MATCH_FOUND" }
                        },
                        "rai": {
                            "raiFilterResult": { "matchState": "NO_MATCH_FOUND" }
                        }
                    }
                }
            })))
            .expect(1)
            .mount(&server)
            .await;

        let pass = ma.sanitize_input("hello world").await.unwrap();
        assert!(pass.matched_filters.is_empty());
        assert_eq!(pass.sdp_deidentified, None);

        // 2. Output multi-filter match (rai nested depth 3 + pi_and_jailbreak + malicious_uris + unknown camelCase key).
        Mock::given(method("POST"))
            .and(path(
                "/v1/projects/my-proj/locations/us-central1/templates/safety-tmpl:sanitizeModelResponse",
            ))
            .and(header("authorization", "Bearer secret-adc-token"))
            .and(body_json(json!({ "modelResponseData": { "text": "bad reply" } })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "sanitizationResult": {
                    "filterMatchState": "MATCH_FOUND",
                    "invocationResult": "SUCCESS",
                    "filterResults": {
                        "rai": {
                            "raiFilterResult": {
                                "executionState": "EXECUTION_SUCCESS",
                                "raiFilterTypeResults": {
                                    "dangerous": { "matchState": "MATCH_FOUND" }
                                }
                            }
                        },
                        "pi_and_jailbreak": {
                            "piAndJailbreakFilterResult": {
                                "matchState": "MATCH_FOUND"
                            }
                        },
                        "malicious_uris": {
                            "maliciousUriFilterResult": {
                                "matchState": "MATCH_FOUND"
                            }
                        },
                        "customTopicFilter": {
                            "customTopicFilterResult": {
                                "matchState": "MATCH_FOUND"
                            }
                        },
                        "csam": {
                            "csamFilterFilterResult": {
                                "matchState": "NO_MATCH_FOUND"
                            }
                        }
                    }
                }
            })))
            .expect(1)
            .mount(&server)
            .await;

        let matched = ma.sanitize_output("bad reply").await.unwrap();
        assert_eq!(
            matched.matched_filters,
            vec![
                "model_armor.custom_topic_filter".to_string(),
                "model_armor.malicious_uris".to_string(),
                "model_armor.pi_and_jailbreak".to_string(),
                "model_armor.rai".to_string(),
            ]
        );
        assert_eq!(matched.sdp_deidentified, None);
    }

    #[tokio::test]
    async fn parses_sdp_deidentify_fallback_and_top_level_policy_fallback() {
        let server = MockServer::start().await;
        let mut cfg = base_cfg("projects/p1/locations/us-east4/templates/sdp-tmpl");
        cfg.endpoint = Some(server.uri());
        let ma = ModelArmor::new("sdp_pol", &cfg, test_auth("tok"), None, None).unwrap();

        // SDP sdpFilterResult.deidentifyResult.data.text extraction.
        Mock::given(method("POST"))
            .and(path(
                "/v1/projects/p1/locations/us-east4/templates/sdp-tmpl:sanitizeUserPrompt",
            ))
            .and(body_json(
                json!({ "userPromptData": { "text": "SSN is 123-45-6789" } }),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "sanitizationResult": {
                    "filterMatchState": "MATCH_FOUND",
                    "invocationResult": "SUCCESS",
                    "filterResults": {
                        "sdp": {
                            "sdpFilterResult": {
                                "inspectResult": { "matchState": "MATCH_FOUND" },
                                "deidentifyResult": {
                                    "matchState": "MATCH_FOUND",
                                    "data": { "text": "SSN is [REDACTED_SSN]" }
                                }
                            }
                        }
                    }
                }
            })))
            .expect(1)
            .mount(&server)
            .await;

        let sdp_res = ma.sanitize_input("SSN is 123-45-6789").await.unwrap();
        assert_eq!(sdp_res.matched_filters, vec!["model_armor.sdp".to_string()]);
        assert_eq!(
            sdp_res.sdp_deidentified.as_deref(),
            Some("SSN is [REDACTED_SSN]")
        );

        // Direct sdp.deidentifyResult.data.text fallback also supported.
        Mock::given(method("POST"))
            .and(path(
                "/v1/projects/p1/locations/us-east4/templates/sdp-tmpl:sanitizeUserPrompt",
            ))
            .and(body_json(
                json!({ "userPromptData": { "text": "email a@b.com" } }),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "sanitizationResult": {
                    "filterMatchState": "MATCH_FOUND",
                    "invocationResult": "SUCCESS",
                    "filterResults": {
                        "sdp": {
                            "deidentifyResult": {
                                "matchState": "MATCH_FOUND",
                                "data": { "text": "email [EMAIL]" }
                            }
                        }
                    }
                }
            })))
            .expect(1)
            .mount(&server)
            .await;

        let sdp_direct = ma.sanitize_input("email a@b.com").await.unwrap();
        assert_eq!(
            sdp_direct.matched_filters,
            vec!["model_armor.sdp".to_string()]
        );
        assert_eq!(
            sdp_direct.sdp_deidentified.as_deref(),
            Some("email [EMAIL]")
        );

        // Top-level MATCH_FOUND without sub-filter match falls back to model_armor.policy.
        Mock::given(method("POST"))
            .and(path(
                "/v1/projects/p1/locations/us-east4/templates/sdp-tmpl:sanitizeModelResponse",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "sanitizationResult": {
                    "filterMatchState": "MATCH_FOUND",
                    "invocationResult": "SUCCESS",
                    "filterResults": {}
                }
            })))
            .expect(1)
            .mount(&server)
            .await;

        let fallback = ma.sanitize_output("opaque hit").await.unwrap();
        assert_eq!(
            fallback.matched_filters,
            vec!["model_armor.policy".to_string()]
        );
        assert_eq!(fallback.sdp_deidentified, None);
    }

    #[tokio::test]
    async fn failures_return_err_and_warn_without_logging_sensitive_text_or_tokens() {
        let server = MockServer::start().await;
        let mut cfg = base_cfg("projects/p1/locations/us-central1/templates/t1");
        cfg.endpoint = Some(server.uri());
        let ma = ModelArmor::new(
            "audit_pol",
            &cfg,
            test_auth("super-secret-bearer-xyz"),
            None,
            None,
        )
        .unwrap();

        // 1. HTTP 503.
        Mock::given(method("POST"))
            .and(body_json(
                json!({ "userPromptData": { "text": "private prompt 503" } }),
            ))
            .respond_with(ResponseTemplate::new(503).set_body_string("upstream unavailable"))
            .mount(&server)
            .await;

        // 2. invocationResult == "FAILURE".
        Mock::given(method("POST"))
            .and(body_json(
                json!({ "userPromptData": { "text": "private prompt failure" } }),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "sanitizationResult": {
                    "invocationResult": "FAILURE",
                    "filterMatchState": "NO_MATCH_FOUND"
                }
            })))
            .mount(&server)
            .await;

        // 3. Oversized > 2 MiB payload.
        let huge = "x".repeat(2 * 1024 * 1024 + 64);
        Mock::given(method("POST"))
            .and(body_json(
                json!({ "modelResponseData": { "text": "private output huge" } }),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_string(huge))
            .mount(&server)
            .await;

        crate::guard::classifier::tests::capture_logs();

        let err_503 = ma.sanitize_input("private prompt 503").await.unwrap_err();
        assert_eq!(err_503.status, Some(503));

        let err_inv = ma
            .sanitize_input("private prompt failure")
            .await
            .unwrap_err();
        assert_eq!(err_inv.kind, "invocation_failure");

        let err_big = ma.sanitize_output("private output huge").await.unwrap_err();
        assert_eq!(err_big.kind, "body_too_large");

        let logs = crate::guard::classifier::tests::take_logs();
        assert!(logs.contains("model armor call failed"), "{logs}");
        assert!(logs.contains("policy=audit_pol"), "{logs}");
        for forbidden in [
            "private prompt 503",
            "private prompt failure",
            "private output huge",
            "super-secret-bearer-xyz",
        ] {
            assert!(
                !logs.contains(forbidden),
                "must never log sensitive data `{forbidden}` in:\n{logs}"
            );
        }
    }

    #[tokio::test]
    async fn deidentify_execution_failure_or_unspecified_match_state_returns_none_for_sdp_text() {
        let server = MockServer::start().await;
        let mut cfg = base_cfg("projects/p1/locations/us-central1/templates/t1");
        cfg.endpoint = Some(server.uri());
        let ma = ModelArmor::new("sdp_fail", &cfg, test_auth("tok"), None, None).unwrap();

        Mock::given(method("POST"))
            .and(body_json(
                json!({ "userPromptData": { "text": "exec-fail" } }),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "sanitizationResult": {
                    "filterMatchState": "MATCH_FOUND",
                    "invocationResult": "SUCCESS",
                    "filterResults": {
                        "sdp": {
                            "sdpFilterResult": {
                                "inspectResult": {
                                    "executionState": "EXECUTION_SUCCESS",
                                    "matchState": "MATCH_FOUND"
                                },
                                "deidentifyResult": {
                                    "executionState": "EXECUTION_FAILURE",
                                    "data": { "text": "raw" }
                                }
                            }
                        }
                    }
                }
            })))
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(body_json(
                json!({ "userPromptData": { "text": "unspec-match" } }),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "sanitizationResult": {
                    "filterMatchState": "MATCH_FOUND",
                    "invocationResult": "SUCCESS",
                    "filterResults": {
                        "sdp": {
                            "sdpFilterResult": {
                                "inspectResult": {
                                    "executionState": "EXECUTION_SUCCESS",
                                    "matchState": "MATCH_FOUND"
                                },
                                "deidentifyResult": {
                                    "executionState": "EXECUTION_SUCCESS",
                                    "matchState": "FILTER_MATCH_STATE_UNSPECIFIED",
                                    "data": { "text": "raw" }
                                }
                            }
                        }
                    }
                }
            })))
            .expect(1)
            .mount(&server)
            .await;

        let r1 = ma.sanitize_input("exec-fail").await.unwrap();
        assert_eq!(r1.matched_filters, vec!["model_armor.sdp".to_string()]);
        assert_eq!(r1.sdp_deidentified, None);

        let r2 = ma.sanitize_input("unspec-match").await.unwrap();
        assert_eq!(r2.matched_filters, vec!["model_armor.sdp".to_string()]);
        assert_eq!(r2.sdp_deidentified, None);
    }

    #[cfg(feature = "server")]
    #[tokio::test]
    async fn model_armor_emits_client_spans_and_propagates_w3c_headers() {
        use opentelemetry::trace::{SpanKind, Status};
        use opentelemetry::{KeyValue, Value};
        use reqwest::header::{HeaderMap, HeaderValue};

        use crate::telemetry::test_tracer;
        use crate::trace_ctx::{
            start_server_span, with_trace_scope, TRACEPARENT_HEADER, TRACESTATE_HEADER,
        };

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(
                "/v1/projects/my-proj/locations/us-central1/templates/safety-tmpl:sanitizeUserPrompt",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "sanitizationResult": {
                    "filterMatchState": "NO_MATCH_FOUND",
                    "invocationResult": "SUCCESS"
                }
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(
                "/v1/projects/my-proj/locations/us-central1/templates/safety-tmpl:sanitizeModelResponse",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "sanitizationResult": {
                    "filterMatchState": "MATCH_FOUND",
                    "invocationResult": "SUCCESS",
                    "filterResults": {
                        "rai": { "raiFilterResult": { "matchState": "MATCH_FOUND" } }
                    }
                }
            })))
            .mount(&server)
            .await;

        let mut cfg = base_cfg("safety-tmpl");
        cfg.project = Some("my-proj".to_string());
        cfg.location = Some("us-central1".to_string());
        cfg.endpoint = Some(server.uri());
        let ma = ModelArmor::new("enterprise", &cfg, test_auth("tok-ma"), None, None).unwrap();

        let (tracer, collector) = test_tracer();
        let mut inbound = HeaderMap::new();
        inbound.insert(
            TRACEPARENT_HEADER,
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        );
        inbound.insert(TRACESTATE_HEADER, HeaderValue::from_static("vendor=acme"));

        let (mut srv_span, srv_scope) =
            start_server_span(&tracer, "HTTP POST /v1/chat/completions", &inbound, vec![]);
        let srv_sid = srv_span.trace_context().span_id;

        with_trace_scope(srv_scope, async {
            let in_res = ma.sanitize_input("hello").await.unwrap();
            assert!(in_res.matched_filters.is_empty());
            let out_res = ma.sanitize_output("bad").await.unwrap();
            assert_eq!(out_res.matched_filters, vec!["model_armor.rai".to_string()]);
        })
        .await;
        srv_span.finish_ok();

        let spans = collector.exported_spans();
        let ma_spans: Vec<_> = spans
            .iter()
            .filter(|s| s.name == "synapse.guard.model_armor")
            .collect();
        assert_eq!(ma_spans.len(), 2, "expected 2 model_armor spans: {spans:?}");

        for (i, (dir, outcome)) in [("input", "pass"), ("output", "match")]
            .into_iter()
            .enumerate()
        {
            let s = ma_spans[i];
            assert_eq!(s.parent_span_id, srv_sid);
            assert_eq!(s.span_kind, SpanKind::Client);
            assert_eq!(s.status, Status::Ok);
            assert!(s
                .attributes
                .contains(&KeyValue::new("synapse.policy", Value::from("enterprise"))));
            assert!(s
                .attributes
                .contains(&KeyValue::new("synapse.direction", Value::from(dir))));
            assert!(s
                .attributes
                .contains(&KeyValue::new("synapse.outcome", Value::from(outcome))));
        }

        let received = server.received_requests().await.unwrap();
        assert_eq!(received.len(), 2);
        for (i, req) in received.iter().enumerate() {
            assert_eq!(
                req.headers[TRACEPARENT_HEADER],
                format!(
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-{:016x}-01",
                    ma_spans[i].span_context.span_id()
                )
            );
            assert_eq!(req.headers[TRACESTATE_HEADER], "vendor=acme");
        }
    }
}
