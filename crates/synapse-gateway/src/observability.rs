//! OpenLLMetry `gen_ai.*` span attributes; metrics are recorded through [`GatewayMetrics`].
//! Both lanes emit the same shape so native-Vertex calls are not blind.

use crate::routing::classify::Lane;
use crate::routing::executor::Completion;
use crate::telemetry::GatewayMetrics;

/// Attributes describing one served request, used to build a tracing span and
/// to emit metrics. `provider`/`model` reflect the leg that actually served.
#[derive(Debug, Clone)]
pub struct GenAiSpan {
    pub system: &'static str, // gen_ai.system: vertexai|openai|dashscope|oai_compat
    pub request_model: String,
    pub response_model: String,
    pub lane: Lane,
    pub route: String,
    pub tenant: String,
    pub workspace: Option<String>,
    pub legs_attempted: u32,
    pub stream: bool,
    pub input_tokens: u64,
    pub output_tokens: u64,
}

/// Map a provider id to its OpenLLMetry `gen_ai.system` value.
pub fn system_for(provider: &str) -> &'static str {
    match provider {
        "vertex" => "vertexai",
        "openai" => "openai",
        "qwen" => "dashscope",
        "typesafe" => "typesafe",
        _ => "oai_compat",
    }
}

impl GenAiSpan {
    pub fn from_completion(
        c: &Completion,
        lane: Lane,
        route: &str,
        tenant: &str,
        workspace: Option<&str>,
        legs_attempted: u32,
        stream: bool,
    ) -> Self {
        Self {
            system: system_for(&c.provider),
            request_model: route.to_string(),
            response_model: c.model.clone(),
            lane,
            route: route.to_string(),
            tenant: tenant.to_string(),
            workspace: workspace.map(str::to_string),
            legs_attempted,
            stream,
            input_tokens: c.input_tokens,
            output_tokens: c.output_tokens,
        }
    }

    /// Record this request on `metrics`.
    pub fn emit_metrics(&self, metrics: &GatewayMetrics, latency_secs: f64) {
        metrics.request(self, latency_secs);
    }

    /// OpenLLMetry + Synapse span attributes for `gen_ai.chat` completion/drop.
    pub fn otel_attributes(&self) -> Vec<opentelemetry::KeyValue> {
        use opentelemetry::KeyValue;
        let lane_str = match self.lane {
            Lane::Standard => "standard",
            Lane::NativeVertex => "native",
            Lane::Jev => "jev",
        };
        let mut attrs = vec![
            KeyValue::new("gen_ai.operation.name", "chat"),
            KeyValue::new("gen_ai.system", self.system),
            KeyValue::new("gen_ai.request.model", self.request_model.clone()),
            KeyValue::new("gen_ai.response.model", self.response_model.clone()),
            KeyValue::new(
                "gen_ai.usage.input_tokens",
                i64::try_from(self.input_tokens).unwrap_or(i64::MAX),
            ),
            KeyValue::new(
                "gen_ai.usage.output_tokens",
                i64::try_from(self.output_tokens).unwrap_or(i64::MAX),
            ),
            KeyValue::new("synapse.route", self.route.clone()),
            KeyValue::new("synapse.lane", lane_str),
            KeyValue::new("synapse.tenant", self.tenant.clone()),
            KeyValue::new("synapse.legs_attempted", i64::from(self.legs_attempted)),
            KeyValue::new("synapse.stream", self.stream),
        ];
        if let Some(ref ws) = self.workspace {
            attrs.push(KeyValue::new("synapse.workspace", ws.clone()));
        }
        attrs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_provider_to_gen_ai_system() {
        assert_eq!(system_for("vertex"), "vertexai");
        assert_eq!(system_for("qwen"), "dashscope");
        assert_eq!(system_for("openai"), "openai");
        assert_eq!(system_for("typesafe"), "typesafe");
        assert_eq!(system_for("oai_compat"), "oai_compat");
    }

    #[test]
    fn from_completion_carries_actual_served_model() {
        let c = Completion {
            provider: "vertex".into(),
            model: "gemini-3-flash".into(),
            content: "x".into(),
            reasoning: None,
            tool_calls: Vec::new(),
            finish_reason: crate::routing::stream::FinishReason::Stop,
            input_tokens: 1,
            output_tokens: 2,
        };
        let span =
            GenAiSpan::from_completion(&c, Lane::Standard, "fast", "acme", Some("ws1"), 2, false);
        assert_eq!(span.system, "vertexai");
        assert_eq!(span.response_model, "gemini-3-flash");
        assert_eq!(span.workspace.as_deref(), Some("ws1"));
        assert_eq!(span.input_tokens, 1);
    }
}
