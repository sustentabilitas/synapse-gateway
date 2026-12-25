//! Configurable input guardrails backed by `llm-guard`.
//! Per-route policy selection with fallback to a `default` policy.
pub mod classifier;
pub mod engine;
pub mod leaves;
pub mod mask;
pub mod model_armor;
pub mod output;
pub mod policy;
pub mod scanners;
pub mod validate;

pub use engine::{GuardDecision, GuardEngine, GuardLane, OutputScan, Screened};
pub use model_armor::{ModelArmor, ModelArmorFailure, ModelArmorRawResult};
pub use policy::{
    Action, ClassifierConfig, ClassifierQuestion, DetailedScanner, GuardrailsConfig,
    ModelArmorConfig, ModelArmorDirection, OnError, Policy, PolicyMode, ScannerSpec, SdpAction,
};
#[cfg(feature = "server")]
pub use validate::{validate_a2a_policies, validate_mcp_policies};
pub use validate::{
    validate_a2a_policy_refs, validate_approval_gate_requires_shared_admin,
    validate_approve_only_on_a2a, validate_approve_requires_tasks_enabled, validate_guardrails,
    validate_mcp_policy_refs, validate_policy_keys,
};
