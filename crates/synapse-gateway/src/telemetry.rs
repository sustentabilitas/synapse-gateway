//! OpenTelemetry metrics. Every instrument the gateway emits lives on one
//! [`GatewayMetrics`], passed explicitly (there is no global recorder). The
//! Prometheus and OTLP exporters sit behind the `server` feature.

use std::collections::HashMap;
use std::sync::Arc;

use opentelemetry::metrics::{
    Counter, Gauge, Histogram, Meter, MeterProvider as _, NoopMeterProvider,
};
use opentelemetry::KeyValue;

use crate::config::LogFormat;
use crate::observability::GenAiSpan;
use crate::routing::classify::Lane;

#[cfg(feature = "server")]
pub use exporter::{
    install, install_tracer, metrics_router, scrape, test_metrics, test_tracer,
    InMemorySpanCollector, MetricsExporter, TracerHandle,
};

/// Initialize the process-global `tracing` subscriber in either plain-text or
/// single-line JSON format (`SYNAPSE_LOG_FORMAT=text|json`), respecting `RUST_LOG`
/// (defaulting to `"info"`). Safe to call more than once (`try_init`).
pub fn init_logging(format: LogFormat) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    match format {
        LogFormat::Text => {
            let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
        }
        LogFormat::Json => {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(filter)
                .json()
                .flatten_event(true)
                .with_current_span(true)
                .with_span_list(false)
                .try_init();
        }
    }
}

/// Build an isolated JSON `tracing` subscriber writing to `writer` without
/// touching the process-global subscriber (for deterministic log-capture tests).
#[doc(hidden)]
pub fn build_json_subscriber_with_writer<W>(
    writer: W,
    filter_directives: &str,
) -> impl tracing::Subscriber + Send + Sync + 'static
where
    W: for<'writer> tracing_subscriber::fmt::MakeWriter<'writer> + Send + Sync + 'static,
{
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(filter_directives))
        .json()
        .flatten_event(true)
        .with_current_span(true)
        .with_span_list(false)
        .with_writer(writer)
        .finish()
}

/// Second-scaled histogram boundaries; OTel's defaults are millisecond-scaled.
pub const SECONDS_BUCKETS: [f64; 14] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0,
];

/// A duration histogram in seconds with [`SECONDS_BUCKETS`] boundaries.
pub fn seconds_histogram(meter: &Meter, name: &'static str) -> Histogram<f64> {
    meter
        .f64_histogram(name)
        .with_boundaries(SECONDS_BUCKETS.to_vec())
        .build()
}

/// Every instrument the gateway records. Build once, share behind an `Arc`.
pub struct GatewayMetrics {
    requests: Counter<u64>,
    request_duration: Histogram<f64>,
    input_tokens: Counter<u64>,
    output_tokens: Counter<u64>,
    embeddings: Counter<u64>,
    embedding_duration: Histogram<f64>,
    passthrough: Counter<u64>,
    passthrough_fallback: Counter<u64>,
    jev_extraction: Counter<u64>,
    ledger_errors: Counter<u64>,
    ledger_dropped: Counter<u64>,
    retry_attempts: Counter<u64>,
    resilience_calls: Counter<u64>,
    resilience_call_duration: Histogram<f64>,
    breaker_transitions: Counter<u64>,
    breaker_state: Gauge<f64>,
    guard_scans: Counter<u64>,
    guard_matches: Counter<u64>,
    guard_scan_duration: Histogram<f64>,
    guard_classifier_score: Histogram<f64>,
    routing_decisions: Counter<u64>,
    routing_decision_duration: Histogram<f64>,
    harness_routing_decisions: Counter<u64>,
    harness_turns: Counter<u64>,
    harness_turn_duration: Histogram<f64>,
    auth_requests: Counter<u64>,
    a2a_requests: Counter<u64>,
    a2a_request_duration: Histogram<f64>,
    mcp_requests: Counter<u64>,
    mcp_request_duration: Histogram<f64>,
    rbac_decisions: Counter<u64>,
    extension_calls: Counter<u64>,
    extension_call_duration: Histogram<f64>,
    model_armor_calls: Counter<u64>,
    model_armor_call_duration: Histogram<f64>,
    config_reloads: Counter<u64>,
    config_revision: Gauge<u64>,
    config_last_reload_timestamp: Gauge<u64>,
    quota_decisions: Counter<u64>,
    quota_syncs: Counter<u64>,
    a2a_tasks_total: Counter<u64>,
    a2a_tasks_active: Gauge<f64>,
    a2a_task_duration: Histogram<f64>,
    a2a_task_late_frames: Counter<u64>,
    /// A task event-log append dropped rather than persisted, for
    /// `synapse_a2a_task_writes_dropped_total` (`tasks/events.rs`, Task 10).
    /// Only ever incremented in `TasksMode::Mirror`: `Broker` fails the
    /// stream instead of dropping (spec §5.4).
    a2a_task_writes_dropped: Counter<u64>,
    /// Task 17 (spec §5.7): the live path lost a `LeaseGuard::acquire` race
    /// against another claimant (almost always the dispatcher mid-`dispatch_
    /// approved`, but possibly another live replica) and proceeded to
    /// broker the call anyway (Ruling G: the A2A live-path lease is
    /// advisory, not authoritative — see `a2a_proxy.rs`'s own docs), for
    /// `synapse_a2a_task_lease_contention_total`.
    a2a_task_lease_contention: Counter<u64>,
    /// Task 18 (spec §5.7): a task the reaper recovered from an expired
    /// lease was transitioned to `Failed` with `failure_reason =
    /// "lease_expired"` — either because its agent card does not declare
    /// `capabilities.streaming` (no basis to resume it), or because one
    /// re-attach attempt did not reach a terminal state. For
    /// `synapse_a2a_lease_expirations_total`. Deliberately not incremented
    /// for a lease the reaper reclaimed and *successfully* resumed to a
    /// terminal state — that is `task_transition`'s own ordinary terminal
    /// count, not an expiration.
    ///
    /// Minor (Task 18 fix round 1): this name drops the `task_` infix its
    /// closest sibling above (`synapse_a2a_task_lease_contention_total`)
    /// carries — `synapse_a2a_lease_expirations_total`, not `synapse_a2a_
    /// task_lease_expirations_total`. That inconsistency is deliberate, not
    /// a typo: the name is brief-mandated (spec §5.7) as written, so it is
    /// kept exactly as specified rather than "fixed" to match its sibling.
    a2a_lease_expirations: Counter<u64>,
    /// Critical 1 (whole-branch review): a task left `InputRequired` with an
    /// operator-approved, still-undispatched `task_approved` event was
    /// driven to a terminal state by some writer other than the dispatcher
    /// (overwhelmingly, the live path completing the continuation the
    /// approval itself invited) before the dispatcher's own sweep ever
    /// claimed it — `TaskBroker::apply`'s `record_abandoned_approval_if_any`
    /// is the one choke point that detects this, for every writer. For
    /// `synapse_a2a_task_approval_abandoned_total`.
    a2a_task_approval_abandoned: Counter<u64>,
    /// One push-notification delivery's terminal outcome (`success`,
    /// `blocked`, `exhausted`, `dropped`), for
    /// `synapse_a2a_push_attempts_total{outcome}` (`tasks/push.rs`, Task 9).
    a2a_push_attempts: Counter<u64>,
    /// Per-agent active-task count backing `a2a_tasks_active`'s gauge, since
    /// an OTel `Gauge` records an absolute value rather than a delta: this is
    /// the running count the delta is computed against. `task_id` threading
    /// (ledger rows, `UsageEntry`) all lives on the request path in
    /// `a2a_proxy.rs`; this is the one piece of bookkeeping state that must
    /// live here because the gauge instrument does.
    active_tasks_by_agent: parking_lot::Mutex<HashMap<String, i64>>,
}

impl Default for GatewayMetrics {
    fn default() -> Self {
        Self::new(&NoopMeterProvider::new().meter("synapse-gateway"))
    }
}

impl GatewayMetrics {
    pub fn new(meter: &Meter) -> Self {
        Self {
            requests: meter.u64_counter("synapse_requests_total").build(),
            request_duration: seconds_histogram(meter, "synapse_request_duration_seconds"),
            input_tokens: meter.u64_counter("synapse_input_tokens_total").build(),
            output_tokens: meter.u64_counter("synapse_output_tokens_total").build(),
            embeddings: meter.u64_counter("synapse_embeddings_total").build(),
            embedding_duration: seconds_histogram(meter, "synapse_embedding_duration_seconds"),
            passthrough: meter.u64_counter("synapse_passthrough_total").build(),
            passthrough_fallback: meter
                .u64_counter("synapse_passthrough_fallback_total")
                .build(),
            jev_extraction: meter.u64_counter("synapse_jev_extraction_total").build(),
            ledger_errors: meter.u64_counter("synapse_ledger_errors_total").build(),
            ledger_dropped: meter.u64_counter("synapse_ledger_dropped_total").build(),
            retry_attempts: meter
                .u64_counter("synapse_resilience_retry_attempts_total")
                .build(),
            resilience_calls: meter.u64_counter("synapse_resilience_calls_total").build(),
            resilience_call_duration: seconds_histogram(
                meter,
                "synapse_resilience_call_duration_seconds",
            ),
            breaker_transitions: meter
                .u64_counter("synapse_resilience_breaker_transitions_total")
                .build(),
            breaker_state: meter.f64_gauge("synapse_resilience_breaker_state").build(),
            guard_scans: meter.u64_counter("synapse_guard_scans_total").build(),
            guard_matches: meter.u64_counter("synapse_guard_matches_total").build(),
            guard_scan_duration: seconds_histogram(meter, "synapse_guard_scan_duration_seconds"),
            guard_classifier_score: meter
                .f64_histogram("synapse_guard_classifier_score")
                .with_boundaries(vec![0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0])
                .build(),
            routing_decisions: meter.u64_counter("synapse_routing_decisions_total").build(),
            routing_decision_duration: seconds_histogram(
                meter,
                "synapse_routing_decision_duration_seconds",
            ),
            harness_routing_decisions: meter
                .u64_counter("synapse_harness_routing_decisions_total")
                .build(),
            harness_turns: meter.u64_counter("synapse_harness_turns_total").build(),
            harness_turn_duration: seconds_histogram(
                meter,
                "synapse_harness_turn_duration_seconds",
            ),
            auth_requests: meter.u64_counter("synapse_auth_requests_total").build(),
            a2a_requests: meter.u64_counter("synapse_a2a_requests_total").build(),
            a2a_request_duration: seconds_histogram(meter, "synapse_a2a_request_duration_seconds"),
            mcp_requests: meter.u64_counter("synapse_mcp_requests_total").build(),
            mcp_request_duration: seconds_histogram(meter, "synapse_mcp_request_duration_seconds"),
            rbac_decisions: meter.u64_counter("synapse_rbac_decisions_total").build(),
            extension_calls: meter.u64_counter("synapse_extension_calls_total").build(),
            extension_call_duration: seconds_histogram(
                meter,
                "synapse_extension_call_duration_seconds",
            ),
            model_armor_calls: meter.u64_counter("synapse_model_armor_calls_total").build(),
            model_armor_call_duration: seconds_histogram(
                meter,
                "synapse_model_armor_call_duration_seconds",
            ),
            config_reloads: meter.u64_counter("synapse_config_reloads_total").build(),
            config_revision: meter.u64_gauge("synapse_config_revision").build(),
            config_last_reload_timestamp: meter
                .u64_gauge("synapse_config_last_reload_timestamp_seconds")
                .build(),
            quota_decisions: meter.u64_counter("synapse_quota_decisions_total").build(),
            quota_syncs: meter.u64_counter("synapse_quota_sync_total").build(),
            a2a_tasks_total: meter.u64_counter("synapse_a2a_tasks_total").build(),
            a2a_tasks_active: meter.f64_gauge("synapse_a2a_tasks_active").build(),
            a2a_task_duration: seconds_histogram(meter, "synapse_a2a_task_duration_seconds"),
            a2a_task_late_frames: meter
                .u64_counter("synapse_a2a_task_late_frames_total")
                .build(),
            a2a_task_writes_dropped: meter
                .u64_counter("synapse_a2a_task_writes_dropped_total")
                .build(),
            a2a_task_lease_contention: meter
                .u64_counter("synapse_a2a_task_lease_contention_total")
                .build(),
            a2a_lease_expirations: meter
                .u64_counter("synapse_a2a_lease_expirations_total")
                .build(),
            a2a_task_approval_abandoned: meter
                .u64_counter("synapse_a2a_task_approval_abandoned_total")
                .build(),
            a2a_push_attempts: meter.u64_counter("synapse_a2a_push_attempts_total").build(),
            active_tasks_by_agent: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    /// Instruments that record nothing, for embedders and tests that never
    /// read metrics.
    pub fn noop() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// One served chat request: count, latency, and token totals.
    pub fn request(&self, span: &GenAiSpan, latency_secs: f64) {
        let labels = [
            KeyValue::new("route", span.route.clone()),
            KeyValue::new("model", span.response_model.clone()),
            KeyValue::new("system", span.system),
            KeyValue::new("lane", lane_label(&span.lane)),
        ];
        self.requests.add(1, &labels);
        self.request_duration.record(latency_secs, &labels);
        self.input_tokens.add(span.input_tokens, &labels);
        self.output_tokens.add(span.output_tokens, &labels);
    }

    pub fn embedding(&self, route: &str, model: &str, provider: &str, secs: f64) {
        let labels = [
            KeyValue::new("route", route.to_string()),
            KeyValue::new("model", model.to_string()),
            KeyValue::new("provider", provider.to_string()),
        ];
        self.embeddings.add(1, &labels);
        self.embedding_duration.record(secs, &labels);
    }

    pub fn passthrough(&self, provider: &'static str, model: &str, action: &str, ok: bool) {
        self.passthrough.add(
            1,
            &[
                KeyValue::new("provider", provider),
                KeyValue::new("model", model.to_string()),
                KeyValue::new("action", action.to_string()),
                KeyValue::new("status", if ok { "ok" } else { "error" }),
            ],
        );
    }

    pub fn passthrough_fallback(&self, from_model: &str, to_model: &str) {
        self.passthrough_fallback.add(
            1,
            &[
                KeyValue::new("from_model", from_model.to_string()),
                KeyValue::new("to_model", to_model.to_string()),
            ],
        );
    }

    pub fn jev_extraction(&self, route: &str, degraded: bool) {
        self.jev_extraction.add(
            1,
            &[
                KeyValue::new("route", route.to_string()),
                KeyValue::new("degraded", degraded.to_string()),
            ],
        );
    }

    pub fn ledger_error(&self, backend: &'static str) {
        self.ledger_errors
            .add(1, &[KeyValue::new("backend", backend)]);
    }

    pub fn ledger_dropped(&self) {
        self.ledger_dropped.add(1, &[]);
    }

    pub fn retry_attempt(&self, label: &'static str) {
        self.retry_attempts.add(1, &[KeyValue::new("label", label)]);
    }

    pub fn resilience_call(&self, label: &'static str, outcome: &'static str, secs: f64) {
        let labels = [
            KeyValue::new("label", label),
            KeyValue::new("outcome", outcome),
        ];
        self.resilience_calls.add(1, &labels);
        self.resilience_call_duration.record(secs, &labels);
    }

    /// A breaker transition plus its new state (0 closed, 1 open, 2 half-open).
    pub fn breaker_transition(&self, name: &'static str, transition: &'static str, state: u8) {
        self.breaker_transitions.add(
            1,
            &[
                KeyValue::new("name", name),
                KeyValue::new("transition", transition),
            ],
        );
        self.breaker_state
            .record(f64::from(state), &[KeyValue::new("name", name)]);
    }

    pub fn guard_scan(
        &self,
        policy: &str,
        lane: &'static str,
        direction: &'static str,
        outcome: &'static str,
        secs: f64,
    ) {
        self.guard_scans.add(
            1,
            &[
                KeyValue::new("policy", policy.to_string()),
                KeyValue::new("lane", lane),
                KeyValue::new("direction", direction),
                KeyValue::new("outcome", outcome),
            ],
        );
        self.guard_scan_duration.record(
            secs,
            &[
                KeyValue::new("policy", policy.to_string()),
                KeyValue::new("lane", lane),
                KeyValue::new("direction", direction),
            ],
        );
    }

    pub fn guard_match(
        &self,
        policy: &str,
        lane: &'static str,
        direction: &'static str,
        scanner: &str,
        severity: &'static str,
    ) {
        self.guard_matches.add(
            1,
            &[
                KeyValue::new("policy", policy.to_string()),
                KeyValue::new("lane", lane),
                KeyValue::new("direction", direction),
                KeyValue::new("scanner", scanner.to_string()),
                KeyValue::new("severity", severity),
            ],
        );
    }

    /// One classifier score for one question of a policy.
    pub fn guard_classifier_score(&self, policy: &str, question: &str, score: f64) {
        self.guard_classifier_score.record(
            score,
            &[
                KeyValue::new("policy", policy.to_string()),
                KeyValue::new("question", question.to_string()),
            ],
        );
    }

    /// One per request to a `jev` route; `tier` is the decided tier.
    pub fn routing_decision(&self, route: &str, tier: &str, outcome: &'static str) {
        self.routing_decisions.add(
            1,
            &[
                KeyValue::new("route", route.to_string()),
                KeyValue::new("tier", tier.to_string()),
                KeyValue::new("outcome", outcome),
            ],
        );
    }

    /// Latency of one Jev decision call.
    pub fn routing_decision_duration(&self, route: &str, secs: f64) {
        self.routing_decision_duration
            .record(secs, &[KeyValue::new("route", route.to_string())]);
    }

    /// One per turn on a 2D `jev` harness route.
    pub fn harness_routing_decision(
        &self,
        route: &str,
        profile: &str,
        base: &str,
        tier: &str,
        outcome: &'static str,
    ) {
        self.harness_routing_decisions.add(
            1,
            &[
                KeyValue::new("route", route.to_string()),
                KeyValue::new("profile", profile.to_string()),
                KeyValue::new("base", base.to_string()),
                KeyValue::new("tier", tier.to_string()),
                KeyValue::new("outcome", outcome),
            ],
        );
    }

    /// One completed or failed UHP harness turn.
    pub fn harness_turn(
        &self,
        route: &str,
        base: &str,
        model: &str,
        status: &'static str,
        secs: f64,
    ) {
        self.harness_turns.add(
            1,
            &[
                KeyValue::new("route", route.to_string()),
                KeyValue::new("base", base.to_string()),
                KeyValue::new("model", model.to_string()),
                KeyValue::new("status", status),
            ],
        );
        self.harness_turn_duration.record(
            secs,
            &[
                KeyValue::new("route", route.to_string()),
                KeyValue::new("base", base.to_string()),
                KeyValue::new("status", status),
            ],
        );
    }

    /// One inbound HTTP authentication check on a gateway route.
    pub fn auth_request(&self, mode: &str, scheme: &str, outcome: &str) {
        self.auth_requests.add(
            1,
            &[
                KeyValue::new("mode", mode.to_string()),
                KeyValue::new("scheme", scheme.to_string()),
                KeyValue::new("outcome", outcome.to_string()),
            ],
        );
    }

    /// One proxied A2A JSON-RPC request (unary or SSE stream).
    pub fn a2a_request(
        &self,
        agent: &str,
        method: &str,
        mode: &'static str,
        outcome: &'static str,
        secs: f64,
    ) {
        self.a2a_requests.add(
            1,
            &[
                KeyValue::new("agent", agent.to_string()),
                KeyValue::new("method", method.to_string()),
                KeyValue::new("mode", mode),
                KeyValue::new("outcome", outcome),
            ],
        );
        self.a2a_request_duration.record(
            secs,
            &[
                KeyValue::new("agent", agent.to_string()),
                KeyValue::new("method", method.to_string()),
            ],
        );
    }

    /// A task reaching (or being created in) `state`, for
    /// `synapse_a2a_tasks_total{agent,state}`.
    pub fn task_transition(&self, agent: &str, state: &'static str) {
        self.a2a_tasks_total.add(
            1,
            &[
                KeyValue::new("agent", agent.to_string()),
                KeyValue::new("state", state),
            ],
        );
    }

    /// A task entering a non-terminal state, for `synapse_a2a_tasks_active{agent}`.
    pub fn task_active_inc(&self, agent: &str) {
        self.record_active_delta(agent, 1);
    }

    /// A task leaving the active set (reaching a terminal state), for
    /// `synapse_a2a_tasks_active{agent}`.
    pub fn task_active_dec(&self, agent: &str) {
        self.record_active_delta(agent, -1);
    }

    fn record_active_delta(&self, agent: &str, delta: i64) {
        let mut counts = self.active_tasks_by_agent.lock();
        let count = counts.entry(agent.to_string()).or_insert(0);
        *count = (*count + delta).max(0);
        self.a2a_tasks_active
            .record(*count as f64, &[KeyValue::new("agent", agent.to_string())]);
    }

    /// A task's lifetime from creation to a terminal state, for
    /// `synapse_a2a_task_duration_seconds{agent,state}`.
    pub fn task_duration(&self, agent: &str, state: &'static str, secs: f64) {
        self.a2a_task_duration.record(
            secs,
            &[
                KeyValue::new("agent", agent.to_string()),
                KeyValue::new("state", state),
            ],
        );
    }

    /// An upstream frame absorbed because it arrived after the task's terminal
    /// state (spec §5.3), for `synapse_a2a_task_late_frames_total`.
    pub fn task_late_frame(&self) {
        self.a2a_task_late_frames.add(1, &[]);
    }

    /// A task event-log append that was dropped rather than persisted
    /// (`TasksMode::Mirror` only — spec §5.4), for
    /// `synapse_a2a_task_writes_dropped_total`.
    pub fn task_write_dropped(&self) {
        self.a2a_task_writes_dropped.add(1, &[]);
    }

    /// The live path lost a lease race and proceeded without it (spec
    /// §5.7's advisory ruling), for `synapse_a2a_task_lease_contention_total`.
    pub fn task_lease_contention(&self) {
        self.a2a_task_lease_contention.add(1, &[]);
    }

    /// The reaper (Task 18) resolved an expired-lease task to `Failed` with
    /// `failure_reason = "lease_expired"`, for
    /// `synapse_a2a_lease_expirations_total`.
    pub fn lease_expiration(&self) {
        self.a2a_lease_expirations.add(1, &[]);
    }

    /// Critical 1 (whole-branch review): an approved action was never
    /// dispatched before its task reached a terminal state, for
    /// `synapse_a2a_task_approval_abandoned_total`.
    pub fn task_approval_abandoned(&self) {
        self.a2a_task_approval_abandoned.add(1, &[]);
    }

    /// One push-notification delivery's terminal outcome — `"success"`,
    /// `"blocked"` (refused by the SSRF address check, no request sent),
    /// `"exhausted"` (every retryable attempt failed, or a single
    /// non-retryable-but-not-blocked failure), or `"dropped"` (the
    /// dispatcher's bounded channel was full) — for
    /// `synapse_a2a_push_attempts_total{outcome}`.
    pub fn push_attempt(&self, outcome: &'static str) {
        self.a2a_push_attempts
            .add(1, &[KeyValue::new("outcome", outcome)]);
    }

    /// One governed MCP request (`tools/call` or `tools/list` as `tool = "_list"`).
    pub fn mcp_request(&self, server: &str, tool: &str, outcome: &'static str, secs: f64) {
        self.mcp_requests.add(
            1,
            &[
                KeyValue::new("server", server.to_string()),
                KeyValue::new("tool", tool.to_string()),
                KeyValue::new("outcome", outcome),
            ],
        );
        self.mcp_request_duration.record(
            secs,
            &[
                KeyValue::new("server", server.to_string()),
                KeyValue::new("tool", tool.to_string()),
            ],
        );
    }

    /// One enforcing RBAC policy evaluation across MCP or A2A surfaces.
    pub fn rbac_decision(&self, surface: &'static str, effect: &'static str) {
        self.rbac_decisions.add(
            1,
            &[
                KeyValue::new("surface", surface),
                KeyValue::new("effect", effect),
            ],
        );
    }

    /// One external service extension callout (`webhook` or `envoy_http`).
    pub fn extension_call(
        &self,
        extension: &str,
        surface: &'static str,
        mode: &'static str,
        outcome: &'static str,
        secs: f64,
    ) {
        self.extension_calls.add(
            1,
            &[
                KeyValue::new("extension", extension.to_string()),
                KeyValue::new("surface", surface),
                KeyValue::new("mode", mode),
                KeyValue::new("outcome", outcome),
            ],
        );
        self.extension_call_duration.record(
            secs,
            &[
                KeyValue::new("extension", extension.to_string()),
                KeyValue::new("surface", surface),
            ],
        );
    }

    /// One Google Cloud Model Armor `:sanitizeUserPrompt` or `:sanitizeModelResponse` call.
    pub fn model_armor_call(
        &self,
        policy: &str,
        direction: &'static str,
        outcome: &'static str,
        secs: f64,
    ) {
        self.model_armor_calls.add(
            1,
            &[
                KeyValue::new("policy", policy.to_string()),
                KeyValue::new("direction", direction),
                KeyValue::new("outcome", outcome),
            ],
        );
        self.model_armor_call_duration.record(
            secs,
            &[
                KeyValue::new("policy", policy.to_string()),
                KeyValue::new("direction", direction),
            ],
        );
    }

    /// Record one configuration reload attempt (`trigger`, `outcome`) and, when
    /// `outcome == "ok"`, update the active revision and last-reload timestamp gauges.
    pub fn config_reload(
        &self,
        trigger: &str,
        outcome: &str,
        revision: Option<u64>,
        loaded_at_unix_secs: Option<u64>,
    ) {
        self.config_reloads.add(
            1,
            &[
                KeyValue::new("trigger", trigger.to_string()),
                KeyValue::new("outcome", outcome.to_string()),
            ],
        );
        if outcome == "ok" {
            if let Some(rev) = revision {
                self.config_revision.record(rev, &[]);
            }
            if let Some(ts) = loaded_at_unix_secs {
                self.config_last_reload_timestamp.record(ts, &[]);
            }
        }
    }

    /// One quota admission evaluation across Model, MCP, or A2A surfaces.
    pub fn quota_decision(
        &self,
        policy: &str,
        surface: &'static str,
        dimension: &'static str,
        outcome: &'static str,
    ) {
        self.quota_decisions.add(
            1,
            &[
                KeyValue::new("policy", policy.to_string()),
                KeyValue::new("surface", surface),
                KeyValue::new("dimension", dimension),
                KeyValue::new("outcome", outcome),
            ],
        );
    }

    /// One background fleet-spend synchronization attempt (`"ok"` or `"error"`).
    pub fn quota_sync(&self, outcome: &'static str) {
        self.quota_syncs
            .add(1, &[KeyValue::new("outcome", outcome)]);
    }
}

fn lane_label(lane: &Lane) -> &'static str {
    match lane {
        Lane::Standard => "standard",
        Lane::NativeVertex => "native",
        Lane::Jev => "jev",
    }
}

#[cfg(feature = "server")]
mod exporter {
    use std::sync::Arc;

    use axum::extract::State;
    use axum::http::{header, StatusCode};
    use axum::response::{IntoResponse, Response};
    use axum::routing::get;
    use axum::Router;
    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_otlp::WithExportConfig;
    use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
    use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider, SpanData, SpanExporter};
    use opentelemetry_sdk::Resource;
    use prometheus::{Registry, TextEncoder, TEXT_FORMAT};
    use tap::Pipe;

    use super::GatewayMetrics;
    use crate::config::OtelTracesSampler;
    use crate::trace_ctx::GatewayTracer;

    /// The Prometheus registry plus the provider feeding it. Keep it alive for
    /// the process lifetime: dropping the last provider handle shuts every
    /// reader down, and scrapes come back empty.
    #[derive(Clone, Debug)]
    pub struct MetricsExporter {
        pub registry: Registry,
        _provider: SdkMeterProvider,
    }

    /// Build the meter provider and the gateway's instruments. Prometheus is
    /// always on; OTLP/HTTP is added when `otlp_endpoint` (a base collector URL
    /// such as `http://collector:4318`) is set. opentelemetry-otlp 0.32 uses
    /// programmatic endpoints verbatim, so `/v1/metrics` is appended here.
    pub fn install(
        otlp_endpoint: Option<&str>,
        service_name: &str,
    ) -> anyhow::Result<(Arc<GatewayMetrics>, MetricsExporter)> {
        let registry = Registry::new();
        let prometheus = opentelemetry_prometheus::exporter()
            .with_registry(registry.clone())
            .without_scope_info()
            .without_target_info()
            .without_counter_suffixes()
            .without_units()
            .build()?;
        let otlp = otlp_endpoint
            .map(|endpoint| {
                opentelemetry_otlp::MetricExporter::builder()
                    .with_http()
                    .with_endpoint(format!("{}/v1/metrics", endpoint.trim_end_matches('/')))
                    .build()
            })
            .transpose()?;
        let provider = SdkMeterProvider::builder()
            .with_reader(prometheus)
            .with_resource(
                Resource::builder()
                    .with_service_name(service_name.to_string())
                    .build(),
            )
            .pipe(|builder| match otlp {
                Some(exporter) => builder.with_reader(PeriodicReader::builder(exporter).build()),
                None => builder,
            })
            .build();
        let metrics = Arc::new(GatewayMetrics::new(&provider.meter("synapse-gateway")));
        Ok((
            metrics,
            MetricsExporter {
                registry,
                _provider: provider,
            },
        ))
    }

    /// A private Prometheus-only exporter for tests.
    #[doc(hidden)]
    pub fn test_metrics() -> (Arc<GatewayMetrics>, MetricsExporter) {
        install(None, "synapse-gateway-test").expect("prometheus exporter builds")
    }

    /// Prometheus text exposition of everything recorded so far.
    #[doc(hidden)]
    pub fn scrape(exporter: &MetricsExporter) -> String {
        encode(exporter).unwrap_or_default()
    }

    fn encode(exporter: &MetricsExporter) -> prometheus::Result<String> {
        TextEncoder::new().encode_to_string(&exporter.registry.gather())
    }

    /// `GET /metrics` (and `GET /`) in Prometheus text format.
    pub fn metrics_router(exporter: MetricsExporter) -> Router {
        Router::new()
            .route("/metrics", get(serve))
            .route("/", get(serve))
            .with_state(exporter)
    }

    async fn serve(State(exporter): State<MetricsExporter>) -> Response {
        match encode(&exporter) {
            Ok(text) => ([(header::CONTENT_TYPE, TEXT_FORMAT)], text).into_response(),
            Err(e) => {
                tracing::error!(error = %e, "prometheus metrics encoding failed");
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        }
    }

    /// Owns the [`SdkTracerProvider`] and exposes a cloneable [`GatewayTracer`].
    /// Call [`TracerHandle::shutdown`] (or [`TracerHandle::shutdown_async`] inside a
    /// Tokio runtime) on graceful exit to flush buffered spans.
    #[derive(Clone, Debug)]
    pub struct TracerHandle {
        provider: SdkTracerProvider,
        tracer: GatewayTracer,
    }

    impl TracerHandle {
        pub fn tracer(&self) -> GatewayTracer {
            self.tracer.clone()
        }

        pub fn force_flush(&self) -> bool {
            self.provider.force_flush().is_ok()
        }

        /// Flush and shut down the underlying `SdkTracerProvider`.
        pub fn shutdown(&self) -> bool {
            self.provider.shutdown().is_ok()
        }

        /// Non-blocking wrapper around [`Self::shutdown`] safe to `.await` from
        /// single-threaded or multi-threaded Tokio runtimes.
        pub async fn shutdown_async(&self) -> bool {
            let provider = self.provider.clone();
            tokio::task::spawn_blocking(move || provider.shutdown().is_ok())
                .await
                .unwrap_or(false)
        }
    }

    fn map_sampler(sampler: OtelTracesSampler) -> Sampler {
        match sampler {
            OtelTracesSampler::AlwaysOn => Sampler::AlwaysOn,
            OtelTracesSampler::AlwaysOff => Sampler::AlwaysOff,
            OtelTracesSampler::TraceIdRatio(r) => Sampler::TraceIdRatioBased(r),
            OtelTracesSampler::ParentBasedAlwaysOn => {
                Sampler::ParentBased(Box::new(Sampler::AlwaysOn))
            }
            OtelTracesSampler::ParentBasedAlwaysOff => {
                Sampler::ParentBased(Box::new(Sampler::AlwaysOff))
            }
            OtelTracesSampler::ParentBasedTraceIdRatio(r) => {
                Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(r)))
            }
        }
    }

    /// Build the OpenTelemetry `SdkTracerProvider` and [`GatewayTracer`].
    ///
    /// When `traces_endpoint` is `Some` (a full `/v1/traces` OTLP/HTTP URL),
    /// attaches a `BatchSpanProcessor` pushing protobuf spans over HTTP. When
    /// `None`, installs a local `SdkTracerProvider` with no exporter so W3C
    /// `TraceId` / `SpanId` generation and sampling decisions still run with
    /// zero network I/O.
    pub fn install_tracer(
        traces_endpoint: Option<&str>,
        service_name: &str,
        sampler: OtelTracesSampler,
    ) -> anyhow::Result<TracerHandle> {
        let otlp = traces_endpoint
            .map(str::trim)
            .filter(|ep| !ep.is_empty())
            .map(|ep| {
                opentelemetry_otlp::SpanExporter::builder()
                    .with_http()
                    .with_endpoint(ep.to_string())
                    .build()
            })
            .transpose()?;

        let provider = SdkTracerProvider::builder()
            .with_sampler(map_sampler(sampler))
            .with_resource(
                Resource::builder()
                    .with_service_name(service_name.to_string())
                    .build(),
            )
            .pipe(|builder| match otlp {
                Some(exporter) => builder.with_batch_exporter(exporter),
                None => builder,
            })
            .build();
        let tracer = GatewayTracer::from_provider(&provider);
        Ok(TracerHandle { provider, tracer })
    }

    /// Synchronous in-memory [`SpanExporter`] for deterministic unit and E2E tests.
    #[derive(Clone, Debug, Default)]
    pub struct InMemorySpanCollector {
        spans: Arc<parking_lot::Mutex<Vec<SpanData>>>,
    }

    impl InMemorySpanCollector {
        pub fn new() -> Self {
            Self::default()
        }

        /// Snapshot of all finished spans exported so far, in completion order.
        pub fn exported_spans(&self) -> Vec<SpanData> {
            self.spans.lock().clone()
        }

        /// Clear all recorded spans.
        pub fn clear(&self) {
            self.spans.lock().clear();
        }
    }

    impl SpanExporter for InMemorySpanCollector {
        async fn export(&self, batch: Vec<SpanData>) -> opentelemetry_sdk::error::OTelSdkResult {
            self.spans.lock().extend(batch);
            Ok(())
        }
    }

    /// Build a deterministic in-memory [`GatewayTracer`] + [`InMemorySpanCollector`]
    /// backed by `SimpleSpanProcessor` so spans appear synchronously upon end/drop.
    #[doc(hidden)]
    pub fn test_tracer() -> (GatewayTracer, InMemorySpanCollector) {
        let collector = InMemorySpanCollector::new();
        let provider = SdkTracerProvider::builder()
            .with_sampler(Sampler::AlwaysOn)
            .with_simple_exporter(collector.clone())
            .build();
        let tracer = GatewayTracer::from_provider(&provider);
        (tracer, collector)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observability::GenAiSpan;
    use crate::routing::classify::Lane;
    use crate::routing::executor::Completion;
    use crate::routing::stream::FinishReason;

    fn span() -> GenAiSpan {
        let c = Completion {
            provider: "qwen".into(),
            model: "qwen-max".into(),
            content: String::new(),
            reasoning: None,
            tool_calls: Vec::new(),
            finish_reason: FinishReason::Stop,
            input_tokens: 3,
            output_tokens: 5,
        };
        GenAiSpan::from_completion(&c, Lane::Standard, "fast", "acme", None, 1, false)
    }

    #[test]
    fn noop_accepts_every_measurement() {
        let m = GatewayMetrics::noop();
        m.request(&span(), 0.1);
        m.embedding("embed", "text-embedding-3-small", "openai", 0.05);
        m.passthrough("vertex", "gemini-2.5-flash", "countTokens", true);
        m.passthrough_fallback("gemini-2.5-pro", "gemini-2.5-flash");
        m.jev_extraction("extract", false);
        m.ledger_error("writer");
        m.ledger_dropped();
        m.retry_attempt("qwen");
        m.resilience_call("qwen", "success", 0.3);
        m.breaker_transition("qwen", "open", 1);
        m.guard_scan("strict", "chat", "input", "block", 0.001);
        m.guard_match("strict", "chat", "input", "ban_substrings", "block");
        m.routing_decision("auto", "hard", "decided");
        m.routing_decision_duration("auto", 0.12);
        m.harness_routing_decision("auto", "repo_engineering", "claude-code", "hard", "decided");
        m.harness_turn("auto", "claude-code", "claude-opus-5", "ok", 1.25);
        m.auth_request("strict", "dpop", "ok");
        m.a2a_request("ghg-emissions", "message/send", "unary", "ok", 0.18);
        m.mcp_request("erp", "read_invoice", "ok", 0.15);
        m.rbac_decision("mcp", "allow");
        m.extension_call("opa-policy", "mcp", "webhook", "allow", 0.015);
        m.model_armor_call("enterprise", "input", "pass", 0.042);
        m.config_reload("boot", "ok", Some(1), Some(1_700_000_000));
        m.quota_decision("_all", "model", "ok", "allowed");
        m.quota_sync("ok");
    }

    #[cfg(feature = "server")]
    #[test]
    fn harness_routing_and_turn_instruments_export() {
        let (m, exporter) = test_metrics();
        m.harness_routing_decision("auto", "repo_engineering", "claude-code", "hard", "decided");
        m.harness_turn("auto", "claude-code", "claude-opus-5", "ok", 1.25);
        let text = scrape(&exporter);
        assert!(
            text.contains(
                r#"synapse_harness_routing_decisions_total{base="claude-code",outcome="decided",profile="repo_engineering",route="auto",tier="hard"} 1"#
            ),
            "{text}"
        );
        assert!(
            text.contains(
                r#"synapse_harness_turns_total{base="claude-code",model="claude-opus-5",route="auto",status="ok"} 1"#
            ),
            "{text}"
        );
        assert!(
            text.contains("synapse_harness_turn_duration_seconds_bucket"),
            "{text}"
        );
    }

    #[cfg(feature = "server")]
    #[test]
    fn routing_decision_instruments_export() {
        let (m, exporter) = test_metrics();
        m.routing_decision("auto", "hard", "decided");
        m.routing_decision_duration("auto", 0.12);
        m.auth_request("strict", "dpop", "ok");
        m.a2a_request("ghg-emissions", "message/send", "unary", "ok", 0.18);
        m.mcp_request("erp", "read_invoice", "ok", 0.15);
        m.rbac_decision("mcp", "allow");
        m.extension_call("opa-policy", "mcp", "webhook", "allow", 0.015);
        m.model_armor_call("enterprise", "input", "pass", 0.042);
        let text = scrape(&exporter);
        assert!(text.contains("synapse_routing_decisions_total"), "{text}");
        ["route=\"auto\"", "tier=\"hard\"", "outcome=\"decided\""]
            .iter()
            .for_each(|label| assert!(text.contains(label), "{label} missing in {text}"));
        assert!(
            !text.contains("synapse_routing_decisions_total_total"),
            "{text}"
        );
        assert!(
            text.contains("synapse_routing_decision_duration_seconds_bucket"),
            "{text}"
        );
        assert!(text.contains("le=\"0.25\""), "{text}");
    }

    #[cfg(feature = "server")]
    #[test]
    fn every_instrument_exports_with_its_labels() {
        let (m, exporter) = test_metrics();
        m.request(&span(), 0.2);
        m.embedding("embed", "text-embedding-3-small", "openai", 0.05);
        m.passthrough("vertex", "gemini-2.5-flash", "countTokens", true);
        m.passthrough_fallback("gemini-2.5-pro", "gemini-2.5-flash");
        m.jev_extraction("extract", false);
        m.ledger_error("writer");
        m.ledger_dropped();
        m.retry_attempt("qwen");
        m.resilience_call("qwen", "success", 0.3);
        m.breaker_transition("qwen", "open", 1);
        m.guard_scan("strict", "chat", "input", "block", 0.001);
        m.guard_match("strict", "chat", "input", "ban_substrings", "block");
        m.routing_decision("auto", "hard", "decided");
        m.routing_decision_duration("auto", 0.12);
        m.auth_request("strict", "dpop", "ok");
        m.a2a_request("ghg-emissions", "message/send", "unary", "ok", 0.18);
        m.mcp_request("erp", "read_invoice", "ok", 0.15);
        m.rbac_decision("mcp", "allow");
        m.extension_call("opa-policy", "mcp", "webhook", "allow", 0.015);
        m.model_armor_call("enterprise", "input", "pass", 0.042);
        let text = scrape(&exporter);
        for line in [
            r#"synapse_requests_total{lane="standard",model="qwen-max",route="fast",system="dashscope"} 1"#,
            r#"synapse_input_tokens_total{lane="standard",model="qwen-max",route="fast",system="dashscope"} 3"#,
            r#"synapse_output_tokens_total{lane="standard",model="qwen-max",route="fast",system="dashscope"} 5"#,
            r#"synapse_request_duration_seconds_count{lane="standard",model="qwen-max",route="fast",system="dashscope"} 1"#,
            r#"synapse_embeddings_total{model="text-embedding-3-small",provider="openai",route="embed"} 1"#,
            r#"synapse_embedding_duration_seconds_count{model="text-embedding-3-small",provider="openai",route="embed"} 1"#,
            r#"synapse_passthrough_total{action="countTokens",model="gemini-2.5-flash",provider="vertex",status="ok"} 1"#,
            r#"synapse_passthrough_fallback_total{from_model="gemini-2.5-pro",to_model="gemini-2.5-flash"} 1"#,
            r#"synapse_jev_extraction_total{degraded="false",route="extract"} 1"#,
            r#"synapse_ledger_errors_total{backend="writer"} 1"#,
            "synapse_ledger_dropped_total 1",
            r#"synapse_resilience_retry_attempts_total{label="qwen"} 1"#,
            r#"synapse_resilience_calls_total{label="qwen",outcome="success"} 1"#,
            r#"synapse_resilience_call_duration_seconds_count{label="qwen",outcome="success"} 1"#,
            r#"synapse_resilience_breaker_transitions_total{name="qwen",transition="open"} 1"#,
            r#"synapse_resilience_breaker_state{name="qwen"} 1"#,
            r#"synapse_guard_scans_total{direction="input",lane="chat",outcome="block",policy="strict"} 1"#,
            r#"synapse_guard_matches_total{direction="input",lane="chat",policy="strict",scanner="ban_substrings",severity="block"} 1"#,
            r#"synapse_guard_scan_duration_seconds_count{direction="input",lane="chat",policy="strict"} 1"#,
            r#"synapse_routing_decisions_total{outcome="decided",route="auto",tier="hard"} 1"#,
            r#"synapse_routing_decision_duration_seconds_count{route="auto"} 1"#,
            r#"synapse_auth_requests_total{mode="strict",outcome="ok",scheme="dpop"} 1"#,
            r#"synapse_a2a_requests_total{agent="ghg-emissions",method="message/send",mode="unary",outcome="ok"} 1"#,
            r#"synapse_a2a_request_duration_seconds_count{agent="ghg-emissions",method="message/send"} 1"#,
            r#"synapse_a2a_request_duration_seconds_bucket{agent="ghg-emissions",method="message/send",le="0.25"} 1"#,
            r#"synapse_mcp_requests_total{outcome="ok",server="erp",tool="read_invoice"} 1"#,
            r#"synapse_mcp_request_duration_seconds_count{server="erp",tool="read_invoice"} 1"#,
            r#"synapse_mcp_request_duration_seconds_bucket{server="erp",tool="read_invoice",le="0.25"} 1"#,
            r#"synapse_rbac_decisions_total{effect="allow",surface="mcp"} 1"#,
            r#"synapse_extension_calls_total{extension="opa-policy",mode="webhook",outcome="allow",surface="mcp"} 1"#,
            r#"synapse_extension_call_duration_seconds_count{extension="opa-policy",surface="mcp"} 1"#,
            r#"synapse_extension_call_duration_seconds_bucket{extension="opa-policy",surface="mcp",le="0.025"} 1"#,
            r#"synapse_model_armor_calls_total{direction="input",outcome="pass",policy="enterprise"} 1"#,
            r#"synapse_model_armor_call_duration_seconds_count{direction="input",policy="enterprise"} 1"#,
            r#"synapse_model_armor_call_duration_seconds_bucket{direction="input",policy="enterprise",le="0.05"} 1"#,
        ] {
            assert!(
                text.lines().any(|l| l == line),
                "missing `{line}` in:\n{text}"
            );
        }
    }

    #[cfg(feature = "server")]
    #[test]
    fn failed_passthrough_and_latest_breaker_state_export() {
        let (m, exporter) = test_metrics();
        m.passthrough("vertex", "gemini-2.5-flash", "countTokens", false);
        m.breaker_transition("qwen", "open", 1);
        m.breaker_transition("qwen", "half_open", 2);
        let text = scrape(&exporter);
        for line in [
            r#"synapse_passthrough_total{action="countTokens",model="gemini-2.5-flash",provider="vertex",status="error"} 1"#,
            r#"synapse_resilience_breaker_state{name="qwen"} 2"#,
        ] {
            assert!(
                text.lines().any(|l| l == line),
                "missing `{line}` in:\n{text}"
            );
        }
    }

    #[cfg(feature = "server")]
    #[test]
    fn exposition_has_seconds_buckets_and_no_otel_artifacts() {
        let (m, exporter) = test_metrics();
        m.request(&span(), 0.2);
        let text = scrape(&exporter);
        assert!(text.contains(
            r#"synapse_request_duration_seconds_bucket{lane="standard",model="qwen-max",route="fast",system="dashscope",le="0.25"} 1"#
        ));
        assert!(!text.contains("otel_scope"));
        assert!(!text.contains("target_info"));
        assert!(!text.contains("_total_total"));
    }

    /// Accept one OTLP request, answer 200, and return its request line.
    #[cfg(feature = "server")]
    fn serve_one_otlp_request(listener: std::net::TcpListener) -> std::io::Result<String> {
        use std::io::{BufRead, BufReader, Read, Write};

        let (mut stream, _) = listener.accept()?;
        stream.set_read_timeout(Some(std::time::Duration::from_secs(5)))?;
        let mut reader = BufReader::new(stream.try_clone()?);
        let head: Vec<String> = std::iter::from_fn(|| {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(n) if n > 0 && line != "\r\n" => Some(line),
                _ => None,
            }
        })
        .collect();
        let body_len = head
            .iter()
            .find_map(|l| {
                l.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .and_then(|v| v.trim().parse::<usize>().ok())
            })
            .unwrap_or(0);
        reader.read_exact(&mut vec![0; body_len])?;
        stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")?;
        Ok(head.into_iter().next().unwrap_or_default())
    }

    /// Install with a local collector, check Prometheus still scrapes, then
    /// drop everything so shutdown flushes one OTLP export to the collector.
    #[cfg(feature = "server")]
    fn assert_otlp_exports_alongside_prometheus() {
        use std::sync::mpsc;
        use std::time::Duration;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || tx.send(serve_one_otlp_request(listener)));

        let (m, exporter) = install(Some(&format!("http://{addr}/")), "synapse-gateway").unwrap();
        m.ledger_dropped();
        assert!(scrape(&exporter).contains("synapse_ledger_dropped_total 1"));
        drop(m);
        drop(exporter);

        let request_line = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("collector received no OTLP export")
            .unwrap();
        assert!(
            request_line.starts_with("POST /v1/metrics"),
            "unexpected request line: {request_line}"
        );
    }

    #[cfg(feature = "server")]
    #[test]
    fn otlp_and_prometheus_readers_coexist() {
        assert_otlp_exports_alongside_prometheus();
    }

    #[cfg(feature = "server")]
    #[tokio::test(flavor = "multi_thread")]
    async fn otlp_exports_when_installed_inside_a_tokio_runtime() {
        assert_otlp_exports_alongside_prometheus();
    }

    #[cfg(feature = "server")]
    #[tokio::test]
    async fn metrics_router_serves_prometheus_text_on_metrics_and_root() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use http_body_util::BodyExt;
        use tower::ServiceExt;

        let (m, exporter) = test_metrics();
        m.ledger_dropped();
        for uri in ["/metrics", "/"] {
            let resp = metrics_router(exporter.clone())
                .oneshot(Request::get(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(resp.headers()["content-type"], "text/plain; version=0.0.4");
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            assert!(String::from_utf8_lossy(&body).contains("synapse_ledger_dropped_total 1"));
        }
    }

    #[cfg(feature = "server")]
    #[tokio::test]
    async fn config_reload_instruments_export_exact_prometheus_names_via_metrics_router() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use http_body_util::BodyExt;
        use tower::ServiceExt;

        let (m, exporter) = test_metrics();
        m.config_reload("boot", "ok", Some(1), Some(1_700_000_000));
        m.config_reload("admin", "ok", Some(2), Some(1_700_000_042));
        // Failed reload increments counter but leaves revision and timestamp gauges untouched.
        m.config_reload("fs_watch", "error", Some(99), Some(1_999_999_999));

        let resp = metrics_router(exporter)
            .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let text = String::from_utf8_lossy(&body);

        for expected in [
            r#"synapse_config_reloads_total{outcome="ok",trigger="boot"} 1"#,
            r#"synapse_config_reloads_total{outcome="ok",trigger="admin"} 1"#,
            r#"synapse_config_reloads_total{outcome="error",trigger="fs_watch"} 1"#,
            "synapse_config_revision 2",
            "synapse_config_last_reload_timestamp_seconds 1700000042",
        ] {
            assert!(
                text.lines().any(|l| l == expected),
                "missing `{expected}` in:\n{text}"
            );
        }
    }

    #[cfg(feature = "server")]
    #[test]
    fn quota_decision_and_sync_instruments_export_prometheus_names() {
        let (m, exporter) = test_metrics();
        m.quota_decision("_all", "model", "ok", "allowed");
        m.quota_decision("tenant-standard", "mcp", "rpm", "rejected");
        m.quota_sync("ok");
        m.quota_sync("error");
        let text = scrape(&exporter);

        for expected in [
            r#"synapse_quota_decisions_total{dimension="ok",outcome="allowed",policy="_all",surface="model"} 1"#,
            r#"synapse_quota_decisions_total{dimension="rpm",outcome="rejected",policy="tenant-standard",surface="mcp"} 1"#,
            r#"synapse_quota_sync_total{outcome="ok"} 1"#,
            r#"synapse_quota_sync_total{outcome="error"} 1"#,
        ] {
            assert!(
                text.lines().any(|l| l == expected),
                "missing `{expected}` in:\n{text}"
            );
        }
    }

    #[derive(Clone, Default)]
    struct SharedBufWriter {
        buf: Arc<parking_lot::Mutex<Vec<u8>>>,
    }

    struct SharedBufGuard {
        buf: Arc<parking_lot::Mutex<Vec<u8>>>,
    }

    impl std::io::Write for SharedBufGuard {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.buf.lock().extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for SharedBufWriter {
        type Writer = SharedBufGuard;

        fn make_writer(&'a self) -> Self::Writer {
            SharedBufGuard {
                buf: Arc::clone(&self.buf),
            }
        }
    }

    #[test]
    fn json_subscriber_emits_single_line_json_with_trace_and_request_correlation() {
        let writer = SharedBufWriter::default();
        let subscriber = build_json_subscriber_with_writer(writer.clone(), "info");

        tracing::subscriber::with_default(subscriber, || {
            let req_span = tracing::info_span!(
                "request",
                trace_id = "4bf92f3577b34da6a3ce929d0e0e4736",
                span_id = "00f067aa0ba902b7",
                request_id = "req-1"
            );
            let _enter = req_span.enter();
            tracing::info!(
                target: "synapse::access",
                method = "POST",
                path = "/v1/chat/completions",
                status = 200u16,
                "http access"
            );
        });

        let raw = String::from_utf8(writer.buf.lock().clone()).unwrap();
        let lines: Vec<&str> = raw.lines().collect();
        assert_eq!(
            lines.len(),
            1,
            "expected single-line JSON output, got:\n{raw}"
        );

        let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(parsed["level"], "INFO");
        assert_eq!(parsed["target"], "synapse::access");
        assert_eq!(parsed["message"], "http access");
        assert_eq!(parsed["method"], "POST");
        assert_eq!(parsed["path"], "/v1/chat/completions");
        assert_eq!(parsed["status"], 200);
        assert!(parsed["timestamp"].as_str().is_some());
        assert_eq!(parsed["span"]["name"], "request");
        assert_eq!(
            parsed["span"]["trace_id"],
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert_eq!(parsed["span"]["span_id"], "00f067aa0ba902b7");
        assert_eq!(parsed["span"]["request_id"], "req-1");
        assert!(parsed.get("spans").is_none());
    }

    #[cfg(feature = "server")]
    #[tokio::test]
    async fn test_tracer_captures_parent_child_hierarchy_attributes_and_deferred_stream_close() {
        use opentelemetry::trace::{SpanKind, Status};
        use opentelemetry::Value;
        use reqwest::header::{HeaderMap, HeaderValue};

        use crate::trace_ctx::{
            inject_current_trace_headers, start_child_span, start_server_span, with_trace_scope,
            TRACEPARENT_HEADER, TRACESTATE_HEADER,
        };

        let (tracer, collector) = test_tracer();

        let mut inbound = HeaderMap::new();
        inbound.insert(
            TRACEPARENT_HEADER,
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        );
        inbound.insert(TRACESTATE_HEADER, HeaderValue::from_static("vendor=acme"));

        let (mut server_span, server_scope) = start_server_span(
            &tracer,
            "HTTP POST /v1/chat/completions",
            &inbound,
            vec![KeyValue::new("http.request.method", "POST")],
        );
        let server_sid = server_span.trace_context().span_id;

        let mut outbound = HeaderMap::new();
        let deferred_chat_span = with_trace_scope(server_scope, async {
            let (mut ext_span, ext_scope) = start_child_span(
                "synapse.extension",
                SpanKind::Client,
                vec![KeyValue::new("synapse.extension.name", "opa")],
            )
            .unwrap();
            with_trace_scope(ext_scope, async {
                inject_current_trace_headers(&mut outbound);
            })
            .await;
            ext_span.finish_err("denied");

            // Start a streaming `gen_ai.chat` span that outlives `server_scope`.
            let (chat_span, _chat_scope) = start_child_span(
                "gen_ai.chat",
                SpanKind::Client,
                vec![KeyValue::new("gen_ai.system", "vertexai")],
            )
            .unwrap();
            chat_span
        })
        .await;

        // Only `synapse.extension` has finished; `gen_ai.chat` and `HTTP POST` are still open!
        assert_eq!(collector.exported_spans().len(), 1);

        let mut deferred_chat_span = deferred_chat_span;
        deferred_chat_span.set_attribute(KeyValue::new("gen_ai.usage.output_tokens", 42i64));
        deferred_chat_span.finish_ok();
        assert_eq!(collector.exported_spans().len(), 2);

        server_span.set_attribute(KeyValue::new("http.response.status_code", 200i64));
        server_span.finish_ok();

        let spans = collector.exported_spans();
        assert_eq!(spans.len(), 3);

        let ext = spans
            .iter()
            .find(|s| s.name == "synapse.extension")
            .unwrap();
        let chat = spans.iter().find(|s| s.name == "gen_ai.chat").unwrap();
        let srv = spans
            .iter()
            .find(|s| s.name == "HTTP POST /v1/chat/completions")
            .unwrap();

        assert_eq!(
            format!("{:032x}", srv.span_context.trace_id()),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert_eq!(format!("{:016x}", srv.parent_span_id), "00f067aa0ba902b7");
        assert!(srv.parent_span_is_remote);
        assert_eq!(srv.span_kind, SpanKind::Server);
        assert_eq!(srv.status, Status::Ok);

        assert_eq!(ext.parent_span_id, server_sid);
        assert!(!ext.parent_span_is_remote);
        assert_eq!(ext.span_kind, SpanKind::Client);
        assert_eq!(ext.status, Status::error("denied"));
        assert_eq!(
            outbound[TRACEPARENT_HEADER],
            format!(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-{:016x}-01",
                ext.span_context.span_id()
            )
        );
        assert_eq!(outbound[TRACESTATE_HEADER], "vendor=acme");

        assert_eq!(chat.parent_span_id, server_sid);
        assert_eq!(chat.span_kind, SpanKind::Client);
        assert_eq!(chat.status, Status::Ok);
        assert!(chat
            .attributes
            .contains(&KeyValue::new("gen_ai.usage.output_tokens", Value::I64(42))));
    }

    #[cfg(feature = "server")]
    #[test]
    fn install_tracer_exports_otlp_traces_on_shutdown_and_respects_samplers() {
        use std::sync::mpsc;
        use std::time::Duration;

        use reqwest::header::HeaderMap;

        use crate::config::OtelTracesSampler;
        use crate::trace_ctx::start_server_span;

        // 1. Live OTLP `/v1/traces` HTTP export flushed on `TracerHandle::shutdown()`.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || tx.send(serve_one_otlp_request(listener)));

        let handle = install_tracer(
            Some(&format!("http://{addr}/v1/traces")),
            "synapse-gateway-test",
            OtelTracesSampler::AlwaysOn,
        )
        .unwrap();
        let (mut span, _scope) = start_server_span(
            &handle.tracer(),
            "HTTP POST /v1/chat/completions",
            &HeaderMap::new(),
            vec![KeyValue::new("synapse.route", "fast")],
        );
        span.finish_ok();
        assert!(handle.shutdown());

        let request_line = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("collector received no OTLP traces export")
            .unwrap();
        assert!(
            request_line.starts_with("POST /v1/traces"),
            "unexpected request line: {request_line}"
        );

        // 2. Local `None` endpoint with `AlwaysOff` runs cleanly with unsampled W3C flags.
        let unsampled_handle = install_tracer(
            None,
            "synapse-gateway-unsampled",
            OtelTracesSampler::AlwaysOff,
        )
        .unwrap();
        let (unsampled_span, _) = start_server_span(
            &unsampled_handle.tracer(),
            "HTTP GET /v1/models",
            &HeaderMap::new(),
            vec![],
        );
        assert!(!unsampled_span.trace_context().trace_flags.is_sampled());
        assert_ne!(
            unsampled_span.trace_id_hex(),
            "00000000000000000000000000000000"
        );
        assert!(unsampled_handle.shutdown());
    }
}
