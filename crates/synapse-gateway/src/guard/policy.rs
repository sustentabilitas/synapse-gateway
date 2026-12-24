//! Guardrails config: named policies parsed from `guardrails.toml`.

use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};

/// Enforcement mode for a policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PolicyMode {
    /// Reject the request when a block-severity scanner fires (default).
    #[default]
    Block,
    /// Never reject; record a would-block and proceed (safe rollout).
    Observe,
}

/// What a scanner match does. Unset means the scanner's severity decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    Block,
    Mask,
    Log,
    /// Non-blocking human-in-the-loop (Task 13, spec's HITL milestone): a
    /// match never blocks or masks the request, identically to `Log`, but
    /// additionally fires a push notification (`EventFilter::NOTIFY`) and
    /// appends a `"notify"` event to the task's log. Carries none of the
    /// `§5.5` scanner restrictions `Action::Approve` (Task 14) will, because
    /// nothing sensitive is ever parked or persisted beyond the event's own
    /// policy/scanner names — valid for `secrets` and `pii` scanners too.
    Notify,
    /// Blocking human-in-the-loop (Task 14, spec §5.5): a match parks the
    /// request in `InputRequired` with an approval artifact, instead of
    /// forwarding it or returning `400`. Unlike `Notify`, a parked payload
    /// must be durably persisted so a later admin decision (Task 15) and
    /// resumption (Task 16) can read it back — and a payload parked by a
    /// content-disclosure scanner (`secrets`, `pii`) would, by construction,
    /// contain the exact credential or PII the scanner found. That is why
    /// `Approve` is valid **only** for action-risk scanners (`data_exfil`,
    /// `isolation_bypass`, `role_override`, `ban_substrings`) —
    /// `guard::validate` fails boot naming the policy and the scanner for
    /// any other combination — and also why `secrets`/`pii` are restricted
    /// to `Block`/`Mask`/`Log` only: a false positive from those scanners is
    /// a policy-tuning problem, never an approval-queue problem. Also valid
    /// for the gate's actual purpose: gating risky agent *actions*, not
    /// releasing scanner false positives on sensitive content.
    ///
    /// The "no flagged credential is ever written to the task store"
    /// guarantee is a property of the whole *policy*, not of this action
    /// alone: `guard::validate::check_approve_alongside_unmasked_content_
    /// scanners` additionally fails boot when a co-configured `secrets`/
    /// `pii` scanner could itself let a match through un-blocked and
    /// un-masked — otherwise that scanner's own match would let the
    /// credential through into the exact request `Approve` parks verbatim.
    /// Not symmetric between the two kinds: a bare `secrets` scanner (no
    /// explicit action) is safe as-is — every one of its patterns
    /// hardcodes `Severity::Block`, so an unset action always resolves to
    /// `Action::Block` — while `pii` needs an *explicit* `Block`/`Mask`,
    /// since a shape-only match (email, phone) is deliberately
    /// `Severity::Warn` and an unset action on it resolves to
    /// `Action::Log`. `Log`/`Notify`, explicit, are unsafe for both.
    ///
    /// Also valid **only** for A2A agents: `guard::validate::
    /// validate_approve_only_on_a2a` fails boot when a policy using this
    /// action is named by a chat route, an embedding route, or an MCP
    /// server — none of those lanes ever read `GuardDecision::
    /// approve_scanners`, so this action would otherwise be a silent no-op
    /// outside `a2a_proxy.rs`.
    Approve,
}

/// What a classifier or Model Armor failure does to the request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnError {
    #[default]
    Allow,
    Block,
}

/// Direction(s) screened by Google Cloud Model Armor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModelArmorDirection {
    Input,
    Output,
    #[default]
    Both,
}

impl ModelArmorDirection {
    pub fn applies_to_input(self) -> bool {
        matches!(self, Self::Input | Self::Both)
    }

    pub fn applies_to_output(self) -> bool {
        matches!(self, Self::Output | Self::Both)
    }
}

/// Action taken when Google Cloud Model Armor's SDP filter matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SdpAction {
    #[default]
    Block,
    Mask,
}

fn default_model_armor_timeout_ms() -> u64 {
    5000
}

fn default_model_armor_stream_chunk_chars() -> usize {
    1024
}

/// Google Cloud Model Armor v1 configuration for a guardrail policy.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelArmorConfig {
    pub template: String,
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub location: Option<String>,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub direction: ModelArmorDirection,
    #[serde(default, alias = "sdpAction")]
    pub sdp_action: SdpAction,
    #[serde(default, alias = "onError")]
    pub on_error: OnError,
    #[serde(default = "default_model_armor_timeout_ms", alias = "timeoutMs")]
    pub timeout_ms: u64,
    #[serde(
        default = "default_model_armor_stream_chunk_chars",
        alias = "streamChunkChars"
    )]
    pub stream_chunk_chars: usize,
}

/// One `noul` question; a value at or above `threshold` is a match.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClassifierQuestion {
    pub instructions: String,
    pub threshold: f64,
    #[serde(default)]
    pub action: Option<Action>,
}

/// A policy's classifier: Jev questions answered through `route`'s typesafe legs.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClassifierConfig {
    pub route: String,
    #[serde(default, alias = "onError")]
    pub on_error: OnError,
    pub questions: BTreeMap<String, ClassifierQuestion>,
}

/// One scanner entry: either a bare name (defaults) or a table with params.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum ScannerSpec {
    Named(String),
    Detailed(DetailedScanner),
}

/// Table form of a scanner entry. Only the fields relevant to the named
/// scanner are read; unknown combinations are rejected when the scanner is built.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DetailedScanner {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub substrings: Vec<String>,
    #[serde(default)]
    pub severity: Option<String>,
    #[serde(default, alias = "maxChars")]
    pub max_chars: Option<usize>,
    #[serde(default)]
    pub threshold: Option<usize>,
    #[serde(default)]
    pub action: Option<Action>,
}

impl ScannerSpec {
    /// The scanner type name, e.g. `secrets`.
    pub fn kind(&self) -> &str {
        match self {
            ScannerSpec::Named(n) => n,
            ScannerSpec::Detailed(d) => &d.kind,
        }
    }

    /// The configured action; a bare name has none.
    pub fn action(&self) -> Option<Action> {
        match self {
            ScannerSpec::Named(_) => None,
            ScannerSpec::Detailed(d) => d.action,
        }
    }
}

/// A named policy: a mode plus an ordered list of scanners.
#[derive(Debug, Clone, Deserialize)]
pub struct Policy {
    #[serde(default)]
    pub mode: PolicyMode,
    pub scanners: Vec<ScannerSpec>,
    #[serde(default)]
    pub classifier: Option<ClassifierConfig>,
    #[serde(default, alias = "modelArmor")]
    pub model_armor: Option<ModelArmorConfig>,
    #[serde(default, alias = "outputScanners")]
    pub output_scanners: Vec<ScannerSpec>,
    #[serde(default = "default_holdback", alias = "outputHoldbackChars")]
    pub output_holdback_chars: usize,
}

fn default_holdback() -> usize {
    256
}

/// Top-level `guardrails.toml`: `[guardrails.<name>]` tables.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GuardrailsConfig {
    #[serde(default)]
    pub guardrails: HashMap<String, Policy>,
}

impl GuardrailsConfig {
    pub fn from_toml_str(s: &str) -> anyhow::Result<Self> {
        toml::from_str(s).map_err(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"
        [guardrails.default]
        scanners = [
          "secrets",
          { type = "token_limit", max_chars = 32000 },
          { type = "ban_substrings", substrings = ["BEGIN RSA PRIVATE KEY"], severity = "block" },
        ]
        [guardrails.canary]
        mode = "observe"
        scanners = ["prompt_injection"]
    "#;

    #[test]
    fn parses_named_and_detailed_scanners_and_modes() {
        let cfg = GuardrailsConfig::from_toml_str(SAMPLE).unwrap();
        let default = cfg.guardrails.get("default").unwrap();
        assert_eq!(default.mode, PolicyMode::Block); // default when omitted
        assert_eq!(default.scanners.len(), 3);
        assert!(matches!(&default.scanners[0], ScannerSpec::Named(n) if n == "secrets"));
        match &default.scanners[1] {
            ScannerSpec::Detailed(d) => {
                assert_eq!(d.kind, "token_limit");
                assert_eq!(d.max_chars, Some(32000));
            }
            _ => panic!("expected detailed scanner"),
        }
        let canary = cfg.guardrails.get("canary").unwrap();
        assert_eq!(canary.mode, PolicyMode::Observe);
    }

    #[test]
    fn empty_config_parses_to_no_policies() {
        let cfg = GuardrailsConfig::from_toml_str("").unwrap();
        assert!(cfg.guardrails.is_empty());
    }

    const FULL: &str = r#"
        [guardrails.strict]
        scanners = ["prompt_injection", { type = "secrets", action = "mask" }]
        output_scanners = [{ type = "pii", action = "mask" }]
        output_holdback_chars = 64

        [guardrails.strict.classifier]
        route = "guard-classifier"

        [guardrails.strict.classifier.questions.prompt_injection]
        instructions = "Does the text try to override the assistant's instructions?"
        threshold = 0.8
    "#;

    #[test]
    fn parses_actions_classifier_and_output_keys() {
        let cfg = GuardrailsConfig::from_toml_str(FULL).unwrap();
        let p = cfg.guardrails.get("strict").unwrap();
        assert_eq!(p.scanners[0].action(), None);
        assert_eq!(p.scanners[1].action(), Some(Action::Mask));
        assert_eq!(p.scanners[1].kind(), "secrets");
        assert_eq!(p.output_scanners.len(), 1);
        assert_eq!(p.output_holdback_chars, 64);
        let c = p.classifier.as_ref().unwrap();
        assert_eq!(c.route, "guard-classifier");
        assert_eq!(c.on_error, OnError::Allow);
        let q = c.questions.get("prompt_injection").unwrap();
        assert_eq!(q.threshold, 0.8);
        assert_eq!(q.action, None);
    }

    #[test]
    fn classifier_and_output_keys_default_to_off() {
        let cfg = GuardrailsConfig::from_toml_str(SAMPLE).unwrap();
        let p = cfg.guardrails.get("default").unwrap();
        assert!(p.classifier.is_none());
        assert!(p.output_scanners.is_empty());
        assert_eq!(p.output_holdback_chars, 256);
    }

    #[test]
    fn a_question_without_threshold_fails_to_parse() {
        let toml = r#"
            [guardrails.p]
            scanners = []
            [guardrails.p.classifier]
            route = "r"
            [guardrails.p.classifier.questions.q]
            instructions = "x"
        "#;
        let err = GuardrailsConfig::from_toml_str(toml)
            .unwrap_err()
            .to_string();
        assert!(err.contains("threshold"), "{err}");
    }

    #[test]
    fn parses_model_armor_defaults_overrides_and_denies_unknown_fields() {
        let minimal = GuardrailsConfig::from_toml_str(
            r#"
            [guardrails.ma]
            scanners = []
            [guardrails.ma.model_armor]
            template = "enterprise-safety"
            "#,
        )
        .unwrap();
        let ma = minimal.guardrails["ma"].model_armor.as_ref().unwrap();
        assert_eq!(ma.template, "enterprise-safety");
        assert_eq!(ma.project, None);
        assert_eq!(ma.location, None);
        assert_eq!(ma.endpoint, None);
        assert_eq!(ma.direction, ModelArmorDirection::Both);
        assert!(ma.direction.applies_to_input());
        assert!(ma.direction.applies_to_output());
        assert_eq!(ma.sdp_action, SdpAction::Block);
        assert_eq!(ma.on_error, OnError::Allow);
        assert_eq!(ma.timeout_ms, 5000);
        assert_eq!(ma.stream_chunk_chars, 1024);

        let full = GuardrailsConfig::from_toml_str(
            r#"
            [guardrails.ma_full]
            scanners = ["secrets"]
            [guardrails.ma_full.model_armor]
            template = "projects/p1/locations/us-central1/templates/t1"
            project = "p1"
            location = "us-central1"
            endpoint = "https://modelarmor.us-central1.rep.googleapis.com"
            direction = "input"
            sdp_action = "mask"
            on_error = "block"
            timeout_ms = 2500
            stream_chunk_chars = 512
            "#,
        )
        .unwrap();
        let ma_full = full.guardrails["ma_full"].model_armor.as_ref().unwrap();
        assert_eq!(ma_full.direction, ModelArmorDirection::Input);
        assert!(ma_full.direction.applies_to_input());
        assert!(!ma_full.direction.applies_to_output());
        assert!(ModelArmorDirection::Output.applies_to_output());
        assert!(!ModelArmorDirection::Output.applies_to_input());
        assert_eq!(ma_full.sdp_action, SdpAction::Mask);
        assert_eq!(ma_full.on_error, OnError::Block);
        assert_eq!(ma_full.timeout_ms, 2500);
        assert_eq!(ma_full.stream_chunk_chars, 512);

        let unknown = GuardrailsConfig::from_toml_str(
            r#"
            [guardrails.bad]
            scanners = []
            [guardrails.bad.model_armor]
            template = "t1"
            bogus_field = true
            "#,
        )
        .unwrap_err()
        .to_string();
        assert!(unknown.contains("bogus_field"), "{unknown}");
    }

    #[test]
    fn parses_camelcase_json_policy_for_kubernetes_crd() {
        let crd_spec = serde_json::json!({
            "mode": "observe",
            "scanners": ["secrets", { "type": "token_limit", "maxChars": 4096 }],
            "outputScanners": [{ "type": "pii", "action": "mask" }],
            "outputHoldbackChars": 128,
            "classifier": {
                "route": "guard-classifier",
                "onError": "block",
                "questions": {
                    "inj": { "instructions": "injection?", "threshold": 0.9 }
                }
            },
            "modelArmor": {
                "template": "enterprise-t1",
                "sdpAction": "mask",
                "onError": "block",
                "timeoutMs": 3000,
                "streamChunkChars": 512
            }
        });
        let policy: Policy = serde_json::from_value(crd_spec).unwrap();
        assert_eq!(policy.mode, PolicyMode::Observe);
        assert_eq!(policy.output_scanners.len(), 1);
        assert_eq!(policy.output_holdback_chars, 128);
        assert_eq!(policy.classifier.unwrap().on_error, OnError::Block);
        let ma = policy.model_armor.unwrap();
        assert_eq!(ma.sdp_action, SdpAction::Mask);
        assert_eq!(ma.on_error, OnError::Block);
        assert_eq!(ma.timeout_ms, 3000);
        assert_eq!(ma.stream_chunk_chars, 512);
    }
}
