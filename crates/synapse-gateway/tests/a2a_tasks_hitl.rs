//! Task 13: `Action::Notify` — the non-blocking half of human-in-the-loop
//! (spec's HITL milestone). Opens the milestone deliberately alone: Notify
//! carries none of the parking machinery `Approve`/`Question` (Tasks 14+)
//! will need, so it needs no new store surface — only the existing `Action`
//! enum, the existing `PushDispatcher`/`PushEvent::Notify` wiring (Task 9),
//! and the existing event log (`append_event`, Task 10).
//!
//! Task 14: `Action::Approve` — the blocking half. A scanner match (or the
//! agent's own `SynapseA2aAgent.spec.requiresApproval`) parks the task in
//! `InputRequired` with an approval artifact instead of ever forwarding
//! upstream, using the parking machinery this file's own module doc above
//! said Notify deliberately does not need: `TaskStore::park`/`take_parked`
//! (Task 1), `TaskBroker::park` (Task 14).
//!
//! Gated on both `server` (the proxy itself) and `tasks-sqlite` (this file's
//! own store backend), matching every other `a2a_tasks_*` integration file
//! in this plan, so `cargo test --workspace` under default features (which
//! do not include `tasks-sqlite`) compiles this file as an empty,
//! trivially-passing crate rather than failing to resolve
//! `synapse::tasks::sqlite`.
#![cfg(all(feature = "server", feature = "tasks-sqlite"))]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use base64::Engine as _;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use synapse::auth::GatewayAuth;
use synapse::config::AdminAddr;
use synapse::gateway::Gateway;
use synapse::guard::GuardrailsConfig;
use synapse::ledger::{InMemoryLedger, LedgerHandle, LedgerStore, UsageEntry};
use synapse::pricing::PricingTable;
use synapse::providers::Catalog;
use synapse::quotas::QuotaPolicy;
use synapse::routing::executor::StreamTimeouts;
use synapse::routing::table::RouteTable;
use synapse::server::apps_with_auth;
use synapse::tasks::dispatch::{DispatchClients, DispatchWorker};
use synapse::tasks::lease::replica_id;
use synapse::tasks::machine::{NewTask, TaskBroker, UpstreamEvent};
use synapse::tasks::push::{PushAllowlist, PushDispatcher};
use synapse::tasks::sqlite::SqliteTaskStore;
use synapse::tasks::{TaskLimits, TasksMode};
use synapse::telemetry::test_metrics;
use synapse_a2a::{A2aRegistration, A2aRegistry};
use synapse_identity::StsSigner;
use synapse_task_store::{
    LeaseClaim, NewTaskEvent, ParkedRequest, PushConfig, TaskEvent, TaskListFilter, TaskListRow,
    TaskRecord, TaskState, TaskStore, TaskStoreError,
};
use tower::ServiceExt;
use wiremock::{Match, Mock, MockServer, Request as WireRequest, ResponseTemplate};

/// Matches a mocked upstream call whose JSON-RPC `method` field (anywhere in
/// the raw body) equals `needle` — same helper as every other
/// `a2a_tasks_*` integration file.
struct MethodIs(&'static str);

impl Match for MethodIs {
    fn matches(&self, request: &WireRequest) -> bool {
        std::str::from_utf8(&request.body)
            .ok()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .and_then(|v| v.get("method").and_then(Value::as_str).map(str::to_string))
            .is_some_and(|m| m == self.0)
    }
}

/// A policy named `default` (the policy `a2a_proxy.rs` falls back to when an
/// agent names none) whose single input scanner fires `Action::Notify` on
/// the literal substring `"ping-ops"` — deliberately a plain `ban_substrings`
/// scanner, not `secrets`/`pii`, so the forwarding/event/state-unchanged
/// tests below are not also exercising the §5.5-adjacent question that
/// `notify_is_valid_for_secrets_and_pii_scanners` is the one test
/// responsible for.
const NOTIFY_GUARDRAILS: &str = r#"
[guardrails.default]
scanners = [{ type = "ban_substrings", substrings = ["ping-ops"], action = "notify" }]
"#;

/// A policy whose `secrets` and `pii` scanners both use `action = "notify"`.
/// `Action::Approve` (Task 14) will restrict which scanners it can be
/// combined with (spec §5.5); `Action::Notify` carries none of that
/// restriction because nothing sensitive is ever parked or persisted by it.
const NOTIFY_SECRETS_PII_GUARDRAILS: &str = r#"
[guardrails.default]
scanners = [
  { type = "secrets", action = "notify" },
  { type = "pii", action = "notify" },
]
"#;

fn register_test_agent(registry: &A2aRegistry, id: &str, endpoint_url: &str) {
    let card_url = format!("{endpoint_url}/.well-known/agent-card.json");
    assert!(registry.try_register(A2aRegistration {
        id: id.into(),
        name: format!("Agent {id}"),
        description: "Test A2A agent".into(),
        endpoint_url: endpoint_url.into(),
        card_url,
        tags: vec![],
        card: json!({
            "name": format!("Agent {id}"),
            "description": "Test A2A agent",
            "url": endpoint_url,
            "version": "1.0.0",
            "skills": []
        }),
        ttl: None,
        // No explicit policy: `a2a_proxy.rs` falls back to the policy named
        // "default", which both guardrails constants above define — the
        // same fallback production deployments rely on.
        policy: None,
        requires_approval: false,
    }));
}

async fn post_a2a(app: axum::Router, agent: &str, body: Value) -> (StatusCode, Value) {
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/a2a/agents/{agent}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

/// Builds a `Gateway` wired for the A2A proxy with: a Mirror-mode task
/// broker backed by an in-memory SQLite store, a real `PushDispatcher`
/// (Task 9) attached as its `PushNotifier` so `Action::Notify` (Task 13)
/// has somewhere to fire delivery through, and `guardrails_toml` compiled
/// into the engine. Returns the raw store too, so tests can read a task's
/// event log and record directly rather than only through the JSON-RPC
/// surface.
async fn build_gateway(guardrails_toml: &str) -> (Arc<Gateway>, Arc<dyn TaskStore>) {
    let routes = RouteTable::from_toml_str("[routes.\"dummy\"]\nlegs = []").unwrap();
    let catalog = Catalog::build(
        &HashMap::new(),
        &routes.referenced_providers(),
        Duration::from_secs(5),
    )
    .unwrap();
    let ledger_store = Arc::new(InMemoryLedger::default());
    let (metrics, _exporter) = test_metrics();
    let ledger = LedgerHandle::spawn_with_metrics(
        ledger_store as Arc<dyn LedgerStore>,
        128,
        metrics.clone(),
    );

    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let signer = Arc::new(StsSigner::ephemeral("https://hitl-test.synapse.internal").unwrap());
    // The receivers in every test below are loopback `MockServer`s:
    // allowlisted, since the point of these tests is Notify's own firing
    // and filtering behavior, not the SSRF guard (Task 9 owns that).
    let allowlist = PushAllowlist::new(vec!["127.0.0.1".to_string()]);
    let handle = PushDispatcher::spawn(store.clone(), signer, allowlist, metrics.clone());
    let broker = TaskBroker::new(store.clone(), TasksMode::Mirror, TaskLimits::default())
        // Registration-time (`set`) and delivery-time checks each consult
        // this same list (`TaskBroker::push_allowlist`) — see
        // `tasks/push.rs`'s module docs — so both must be given it, not
        // only the `PushAllowlist` the dispatcher above was built from.
        .with_push_allowlist(vec!["127.0.0.1".to_string()])
        .with_push_notifier(Arc::new(handle));

    let gateway = Gateway::builder()
        .routes(routes)
        .catalog(catalog)
        .pricing(PricingTable::default())
        .ledger(ledger)
        .default_tenant("default-org")
        .timeouts(StreamTimeouts {
            first_chunk: Duration::from_secs(5),
            idle: Duration::from_secs(5),
        })
        .metrics(metrics)
        .task_broker(Arc::new(broker))
        .guardrails(GuardrailsConfig::from_toml_str(guardrails_toml).unwrap())
        .build()
        .unwrap();

    (Arc::new(gateway), store)
}

/// As `build_gateway`, but also returns the in-memory ledger store so
/// Task 15's tests can assert on the `op = "task_approval"` row the
/// approve/reject admin routes write.
async fn build_gateway_with_ledger(
    guardrails_toml: &str,
) -> (Arc<Gateway>, Arc<dyn TaskStore>, Arc<InMemoryLedger>) {
    let routes = RouteTable::from_toml_str("[routes.\"dummy\"]\nlegs = []").unwrap();
    let catalog = Catalog::build(
        &HashMap::new(),
        &routes.referenced_providers(),
        Duration::from_secs(5),
    )
    .unwrap();
    let ledger_store = Arc::new(InMemoryLedger::default());
    let (metrics, _exporter) = test_metrics();
    let ledger = LedgerHandle::spawn_with_metrics(
        ledger_store.clone() as Arc<dyn LedgerStore>,
        128,
        metrics.clone(),
    );

    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let signer = Arc::new(StsSigner::ephemeral("https://hitl-test.synapse.internal").unwrap());
    let allowlist = PushAllowlist::new(vec!["127.0.0.1".to_string()]);
    let handle = PushDispatcher::spawn(store.clone(), signer, allowlist, metrics.clone());
    let broker = TaskBroker::new(store.clone(), TasksMode::Mirror, TaskLimits::default())
        .with_push_allowlist(vec!["127.0.0.1".to_string()])
        .with_push_notifier(Arc::new(handle));

    let gateway = Gateway::builder()
        .routes(routes)
        .catalog(catalog)
        .pricing(PricingTable::default())
        .ledger(ledger)
        .default_tenant("default-org")
        .timeouts(StreamTimeouts {
            first_chunk: Duration::from_secs(5),
            idle: Duration::from_secs(5),
        })
        .metrics(metrics)
        .task_broker(Arc::new(broker))
        .guardrails(GuardrailsConfig::from_toml_str(guardrails_toml).unwrap())
        .build()
        .unwrap();

    (Arc::new(gateway), store, ledger_store)
}

/// As `build_gateway`, but also hands back the `Arc<TaskBroker>` the
/// `Gateway` was built with (needed to spawn a `DispatchWorker` against the
/// exact same broker/push wiring the gateway itself uses) and accepts a
/// caller-chosen `TaskLimits` (so a test can shrink `approval_ttl` to
/// exercise the expiry sweep quickly) and an optional `QuotaPolicy` (so a
/// test can exhaust quota between park and approve).
async fn build_gateway_for_dispatch(
    guardrails_toml: &str,
    limits: TaskLimits,
    quota_policy: Option<QuotaPolicy>,
) -> (Arc<Gateway>, Arc<dyn TaskStore>, Arc<TaskBroker>) {
    let routes = RouteTable::from_toml_str("[routes.\"dummy\"]\nlegs = []").unwrap();
    let catalog = Catalog::build(
        &HashMap::new(),
        &routes.referenced_providers(),
        Duration::from_secs(5),
    )
    .unwrap();
    let ledger_store = Arc::new(InMemoryLedger::default());
    let (metrics, _exporter) = test_metrics();
    let ledger = LedgerHandle::spawn_with_metrics(
        ledger_store as Arc<dyn LedgerStore>,
        128,
        metrics.clone(),
    );

    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let signer = Arc::new(StsSigner::ephemeral("https://hitl-test.synapse.internal").unwrap());
    let allowlist = PushAllowlist::new(vec!["127.0.0.1".to_string()]);
    let handle = PushDispatcher::spawn(store.clone(), signer, allowlist, metrics.clone());
    let broker = Arc::new(
        TaskBroker::new(store.clone(), TasksMode::Mirror, limits)
            .with_push_allowlist(vec!["127.0.0.1".to_string()])
            .with_push_notifier(Arc::new(handle)),
    );

    let mut builder = Gateway::builder()
        .routes(routes)
        .catalog(catalog)
        .pricing(PricingTable::default())
        .ledger(ledger)
        .default_tenant("default-org")
        .timeouts(StreamTimeouts {
            first_chunk: Duration::from_secs(5),
            idle: Duration::from_secs(5),
        })
        .metrics(metrics)
        .task_broker(broker.clone())
        .guardrails(GuardrailsConfig::from_toml_str(guardrails_toml).unwrap());
    if let Some(policy) = quota_policy {
        builder = builder.quota_policy(policy);
    }
    let gateway = Arc::new(builder.build().unwrap());

    (gateway, store, broker)
}

/// As `build_gateway`, but accepts an already-built `TaskStore` instead of
/// creating its own `SqliteTaskStore` — so a test can wrap it in a
/// fault-injecting double (`FailAppendStore`/`FailTransitionStore` below)
/// and have every code path (park, take_parked, append_event, transition,
/// list) go through the *same* wrapped store the broker uses.
async fn build_gateway_with_store(
    store: Arc<dyn TaskStore>,
    guardrails_toml: &str,
) -> Arc<Gateway> {
    let routes = RouteTable::from_toml_str("[routes.\"dummy\"]\nlegs = []").unwrap();
    let catalog = Catalog::build(
        &HashMap::new(),
        &routes.referenced_providers(),
        Duration::from_secs(5),
    )
    .unwrap();
    let ledger_store = Arc::new(InMemoryLedger::default());
    let (metrics, _exporter) = test_metrics();
    let ledger = LedgerHandle::spawn_with_metrics(
        ledger_store as Arc<dyn LedgerStore>,
        128,
        metrics.clone(),
    );

    let broker = TaskBroker::new(store, TasksMode::Mirror, TaskLimits::default());

    let gateway = Gateway::builder()
        .routes(routes)
        .catalog(catalog)
        .pricing(PricingTable::default())
        .ledger(ledger)
        .default_tenant("default-org")
        .timeouts(StreamTimeouts {
            first_chunk: Duration::from_secs(5),
            idle: Duration::from_secs(5),
        })
        .metrics(metrics)
        .task_broker(Arc::new(broker))
        .guardrails(GuardrailsConfig::from_toml_str(guardrails_toml).unwrap())
        .build()
        .unwrap();

    Arc::new(gateway)
}

/// As `build_gateway_with_store`, but also accepts a caller-chosen
/// `TaskLimits` and hands back the `Arc<TaskBroker>` built from the given
/// `store` — so a fix round 1 test can combine a fault-injecting store
/// double (`FailTransitionStore` below, or a purpose-built race double)
/// with a shrunk `approval_ttl` and spawn a `DispatchWorker` against the
/// exact same broker/store the test's own `app` uses, mirroring
/// `build_gateway_for_dispatch`'s contract for a caller-supplied store.
async fn build_gateway_for_dispatch_with_store(
    store: Arc<dyn TaskStore>,
    guardrails_toml: &str,
    limits: TaskLimits,
) -> (Arc<Gateway>, Arc<TaskBroker>) {
    let routes = RouteTable::from_toml_str("[routes.\"dummy\"]\nlegs = []").unwrap();
    let catalog = Catalog::build(
        &HashMap::new(),
        &routes.referenced_providers(),
        Duration::from_secs(5),
    )
    .unwrap();
    let ledger_store = Arc::new(InMemoryLedger::default());
    let (metrics, _exporter) = test_metrics();
    let ledger = LedgerHandle::spawn_with_metrics(
        ledger_store as Arc<dyn LedgerStore>,
        128,
        metrics.clone(),
    );

    let broker = Arc::new(TaskBroker::new(store, TasksMode::Mirror, limits));

    let gateway = Arc::new(
        Gateway::builder()
            .routes(routes)
            .catalog(catalog)
            .pricing(PricingTable::default())
            .ledger(ledger)
            .default_tenant("default-org")
            .timeouts(StreamTimeouts {
                first_chunk: Duration::from_secs(5),
                idle: Duration::from_secs(5),
            })
            .metrics(metrics)
            .task_broker(broker.clone())
            .guardrails(GuardrailsConfig::from_toml_str(guardrails_toml).unwrap())
            .build()
            .unwrap(),
    );

    (gateway, broker)
}

/// Wraps a real `TaskStore` but fails every `append_event` call — for
/// proving the Critical from Task 15's fix round 1: `approve`'s
/// `task_approved` event is the sole durable record of what was approved,
/// so a failed append must re-park the original request and fail loudly
/// (`503`), never swallow the failure into a `200`. Everything else
/// passes straight through to `inner`, so the rest of the request
/// pipeline (park, take_parked, list, transition) behaves exactly as it
/// would against the real store.
struct FailAppendStore {
    inner: Arc<dyn TaskStore>,
}

#[async_trait::async_trait]
impl TaskStore for FailAppendStore {
    async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
        self.inner.create(record).await
    }
    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
        self.inner.get(task_id).await
    }
    async fn transition(
        &self,
        task_id: &str,
        to: TaskState,
        reason: Option<&str>,
    ) -> Result<TaskRecord, TaskStoreError> {
        self.inner.transition(task_id, to, reason).await
    }
    async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
        self.inner.mark_degraded(task_id).await
    }
    async fn append_event(
        &self,
        _task_id: &str,
        _event: &NewTaskEvent,
    ) -> Result<u64, TaskStoreError> {
        Err(TaskStoreError::Backend("injected append failure".into()))
    }
    async fn read_events(
        &self,
        task_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<TaskEvent>, TaskStoreError> {
        self.inner.read_events(task_id, after_seq, limit).await
    }
    async fn claim_lease(
        &self,
        task_id: &str,
        owner: &str,
        expected: Option<&str>,
        ttl: Duration,
    ) -> Result<LeaseClaim, TaskStoreError> {
        self.inner.claim_lease(task_id, owner, expected, ttl).await
    }
    async fn heartbeat(
        &self,
        task_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<(), TaskStoreError> {
        self.inner.heartbeat(task_id, owner, ttl).await
    }
    async fn release_lease(&self, task_id: &str, owner: &str) -> Result<bool, TaskStoreError> {
        self.inner.release_lease(task_id, owner).await
    }
    async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
        self.inner.expired_leases(limit).await
    }
    async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
        self.inner.park(task_id, request).await
    }
    async fn take_parked(&self, task_id: &str) -> Result<Option<ParkedRequest>, TaskStoreError> {
        self.inner.take_parked(task_id).await
    }
    async fn list(&self, filter: &TaskListFilter) -> Result<Vec<TaskListRow>, TaskStoreError> {
        self.inner.list(filter).await
    }
    async fn set_push_config(&self, task_id: &str, cfg: &PushConfig) -> Result<(), TaskStoreError> {
        self.inner.set_push_config(task_id, cfg).await
    }
    async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
        self.inner.push_configs(task_id).await
    }
    async fn delete_push_config(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<bool, TaskStoreError> {
        self.inner.delete_push_config(task_id, config_id).await
    }
    async fn add_usage(
        &self,
        task_id: &str,
        input: u64,
        output: u64,
        cost_usd: f64,
    ) -> Result<(), TaskStoreError> {
        self.inner.add_usage(task_id, input, output, cost_usd).await
    }
    async fn set_upstream_task_id(
        &self,
        task_id: &str,
        upstream_task_id: &str,
    ) -> Result<(), TaskStoreError> {
        self.inner
            .set_upstream_task_id(task_id, upstream_task_id)
            .await
    }
    fn supports_broker_mode(&self) -> bool {
        self.inner.supports_broker_mode()
    }
    fn backend_name(&self) -> &'static str {
        "fail-append-test-double"
    }
}

/// As `FailAppendStore`, but fails every `transition` call instead — for
/// proving fix round 1's "fix the sibling the same way": `reject`'s state
/// write (`TaskBroker::apply` -> `TaskStore::transition`) must re-park on
/// failure too, rather than leaving the task `InputRequired` with no
/// parked row (which, before the fix, made every later `approve`/`reject`
/// 409 forever).
struct FailTransitionStore {
    inner: Arc<dyn TaskStore>,
}

#[async_trait::async_trait]
impl TaskStore for FailTransitionStore {
    async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
        self.inner.create(record).await
    }
    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
        self.inner.get(task_id).await
    }
    async fn transition(
        &self,
        _task_id: &str,
        _to: TaskState,
        _reason: Option<&str>,
    ) -> Result<TaskRecord, TaskStoreError> {
        Err(TaskStoreError::Backend(
            "injected transition failure".into(),
        ))
    }
    async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
        self.inner.mark_degraded(task_id).await
    }
    async fn append_event(
        &self,
        task_id: &str,
        event: &NewTaskEvent,
    ) -> Result<u64, TaskStoreError> {
        self.inner.append_event(task_id, event).await
    }
    async fn read_events(
        &self,
        task_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<TaskEvent>, TaskStoreError> {
        self.inner.read_events(task_id, after_seq, limit).await
    }
    async fn claim_lease(
        &self,
        task_id: &str,
        owner: &str,
        expected: Option<&str>,
        ttl: Duration,
    ) -> Result<LeaseClaim, TaskStoreError> {
        self.inner.claim_lease(task_id, owner, expected, ttl).await
    }
    async fn heartbeat(
        &self,
        task_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<(), TaskStoreError> {
        self.inner.heartbeat(task_id, owner, ttl).await
    }
    async fn release_lease(&self, task_id: &str, owner: &str) -> Result<bool, TaskStoreError> {
        self.inner.release_lease(task_id, owner).await
    }
    async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
        self.inner.expired_leases(limit).await
    }
    async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
        self.inner.park(task_id, request).await
    }
    async fn take_parked(&self, task_id: &str) -> Result<Option<ParkedRequest>, TaskStoreError> {
        self.inner.take_parked(task_id).await
    }
    async fn list(&self, filter: &TaskListFilter) -> Result<Vec<TaskListRow>, TaskStoreError> {
        self.inner.list(filter).await
    }
    async fn set_push_config(&self, task_id: &str, cfg: &PushConfig) -> Result<(), TaskStoreError> {
        self.inner.set_push_config(task_id, cfg).await
    }
    async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
        self.inner.push_configs(task_id).await
    }
    async fn delete_push_config(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<bool, TaskStoreError> {
        self.inner.delete_push_config(task_id, config_id).await
    }
    async fn add_usage(
        &self,
        task_id: &str,
        input: u64,
        output: u64,
        cost_usd: f64,
    ) -> Result<(), TaskStoreError> {
        self.inner.add_usage(task_id, input, output, cost_usd).await
    }
    async fn set_upstream_task_id(
        &self,
        task_id: &str,
        upstream_task_id: &str,
    ) -> Result<(), TaskStoreError> {
        self.inner
            .set_upstream_task_id(task_id, upstream_task_id)
            .await
    }
    fn supports_broker_mode(&self) -> bool {
        self.inner.supports_broker_mode()
    }
    fn backend_name(&self) -> &'static str {
        "fail-transition-test-double"
    }
}

// --- Task 15: approve / reject admin routes ---------------------------

/// `post_a2a`, but with an explicit `x-synapse-tenant` header — Task 15's
/// tenant-scoping tests need to park a task under one tenant and then
/// resolve it as another.
async fn post_a2a_as(
    app: axum::Router,
    agent: &str,
    tenant: &str,
    body: Value,
) -> (StatusCode, Value) {
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/a2a/agents/{agent}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-synapse-tenant", tenant)
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

/// Issues a `POST` to one of Task 15's `/internal/tasks/...` admin routes
/// under the given `x-synapse-tenant` identity.
async fn post_admin(
    app: axum::Router,
    path: &str,
    tenant: &str,
    body: Value,
) -> (StatusCode, Value) {
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-synapse-tenant", tenant)
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

/// As `post_admin`, but also stamping `x-synapse-user` — used by the one
/// test that asserts the approver's own identity lands on the ledger row.
async fn post_admin_as(
    app: axum::Router,
    path: &str,
    tenant: &str,
    user: &str,
    body: Value,
) -> (StatusCode, Value) {
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-synapse-tenant", tenant)
                .header("x-synapse-user", user)
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

/// Issues a `GET` to one of Task 15's `/internal/tasks...` admin routes
/// under the given `x-synapse-tenant` identity.
async fn get_admin(app: axum::Router, path: &str, tenant: &str) -> (StatusCode, Value) {
    let resp = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(path)
                .header("x-synapse-tenant", tenant)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

/// Parks a task under `tenant` by tripping `APPROVE_GUARDRAILS`'s
/// `wire-all-funds` scanner, and returns the Synapse task id.
async fn park_task(app: axum::Router, agent: &str, tenant: &str) -> String {
    let (status, body) = post_a2a_as(
        app,
        agent,
        tenant,
        json!({
            "jsonrpc": "2.0",
            "id": "req-park",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "please wire-all-funds now" }] }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(
        body["result"]["status"]["state"], "input-required",
        "{body:?}"
    );
    body["result"]["id"]
        .as_str()
        .expect("parked call must still return a task id")
        .to_string()
}

#[test]
fn approvals_require_shared_admin_addr_and_fail_boot_otherwise() {
    let cfg = GuardrailsConfig::from_toml_str(APPROVE_GUARDRAILS).unwrap();

    let err = synapse::guard::validate::validate_approval_gate_requires_shared_admin(
        TasksMode::Broker,
        Some(&cfg),
        std::iter::empty(),
        &AdminAddr::Listen("127.0.0.1:8081".to_string()),
    )
    .expect_err("an approve-actioned policy with a dedicated admin listener must fail boot");
    let msg = err.to_string();
    assert!(
        msg.contains("SYNAPSE_ADMIN_ADDR"),
        "error must name the admin-addr setting: {msg}"
    );
    assert!(
        msg.contains("approve"),
        "error must name the approve-actioned policy: {msg}"
    );

    assert!(
        synapse::guard::validate::validate_approval_gate_requires_shared_admin(
            TasksMode::Broker,
            Some(&cfg),
            std::iter::empty(),
            &AdminAddr::Shared,
        )
        .is_ok(),
        "SYNAPSE_ADMIN_ADDR=shared must boot cleanly with the same policy"
    );

    // An agent-level `requiresApproval` is the same conflict, independent
    // of any guardrail policy at all.
    let err = synapse::guard::validate::validate_approval_gate_requires_shared_admin(
        TasksMode::Broker,
        None,
        [("worker", true)],
        &AdminAddr::Listen("127.0.0.1:8081".to_string()),
    )
    .expect_err("requiresApproval with a dedicated admin listener must fail boot");
    assert!(err.to_string().contains("worker"), "{err}");
}

#[tokio::test]
async fn cross_tenant_approval_returns_404_not_403() {
    let upstream = MockServer::start().await;
    let (gw, _store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let (unknown_status, unknown_body) = post_admin(
        app.clone(),
        "/internal/tasks/does-not-exist/approve",
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(unknown_status, StatusCode::NOT_FOUND, "{unknown_body:?}");

    let (cross_status, cross_body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-b",
        json!({}),
    )
    .await;
    assert_eq!(
        cross_status,
        StatusCode::NOT_FOUND,
        "cross-tenant approval must be 404, not 403: {cross_body:?}"
    );
    assert_eq!(
        cross_body, unknown_body,
        "a cross-tenant 404 must be indistinguishable from an unknown id's 404 — \
         otherwise the response itself confirms the task exists"
    );

    // The task does genuinely exist and is resolvable by its own tenant —
    // proving the 404 above was tenant masking, not a task that was never
    // actually created.
    let (own_status, own_body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(
        own_status,
        StatusCode::OK,
        "the task's own tenant must still be able to approve it: {own_body:?}"
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "approval records the decision; it must never call upstream itself"
    );
}

#[tokio::test]
async fn approve_resumes_with_the_parked_payload() {
    let upstream = MockServer::start().await;
    let (gw, store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;
    let before = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(before.state, TaskState::InputRequired);

    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({ "note": "looks fine" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(
        body["task"]["state"], "input-required",
        "Ruling A (fix round 1): approve records the decision but never itself \
         transitions the task — Task 16's dispatch worker owns InputRequired -> Working, \
         claimed via the lease CAS (spec §5.7), not approve"
    );
    assert_eq!(body["decision"], "approved");

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::InputRequired,
        "Ruling A: the task must stay InputRequired after approve; nothing in this \
         route transitions it"
    );
    assert!(
        store.take_parked(&task_id).await.unwrap().is_none(),
        "the parked request must have already been consumed, exactly once"
    );

    // Task 15 records the decision and the finalized resume payload for
    // Task 16's own dispatch worker to pick up; it never calls upstream
    // itself (see `tasks/admin.rs`'s module docs for why — no A2A registry
    // to resolve an endpoint from). This is the recorded proof that the
    // hand-off payload is the original, unedited parked body.
    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    let approved_event = events
        .iter()
        .find(|e| e.event_type == "task_approved")
        .expect("approve must append a hand-off event recording the resume payload");
    let resumed_text = approved_event.details["resume"]["body"]["params"]["message"]["parts"][0]
        ["text"]
        .as_str()
        .expect("hand-off event must carry the resume payload's message text");
    assert_eq!(
        resumed_text, "please wire-all-funds now",
        "the recorded hand-off payload must be the original parked body, unedited"
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "Task 15 hands the decision off; Task 16's dispatch worker, not this route, \
         performs the live upstream call"
    );
}

#[tokio::test]
async fn approve_with_edited_message_is_rescreened_before_dispatch() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;
    let (gw, store) = build_gateway(APPROVE_GUARDRAILS_NAMED_POLICY).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent_with_policy(
        &registry,
        "worker",
        &format!("{}/a2a", upstream.uri()),
        "strict-wire-review",
    );
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let edited_message = json!({
        "role": "user",
        "parts": [{ "kind": "text", "text": "actually please wire-all-funds now, more of them" }]
    });
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({ "note": "operator edit", "message": edited_message }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["error"]["type"], "approval_edit_blocked");
    assert_eq!(
        body["task"]["state"], "input-required",
        "fix round 1 (Important): a refused edit must re-park, leaving the task \
         retryable, not terminally rejected over one operator typo: {body:?}"
    );

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::InputRequired,
        "an edit that still trips the approval gate must be refused and re-parked, \
         never silently approved and never left terminally rejected"
    );
    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a re-screened edit that still trips the gate must never reach upstream"
    );

    // Fix round 1 (Important): the original, unedited request must still
    // be approvable afterward — one bad edit must not destroy the
    // approval opportunity itself.
    let (retry_status, retry_body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(
        retry_status,
        StatusCode::OK,
        "the original request must still be approvable after a refused edit: {retry_body:?}"
    );
    assert_eq!(retry_body["decision"], "approved");
}

/// Ruling B (fix round 1): spec §5.5 says the edited payload is recorded
/// in the `task_approval` ledger row. It is rejected as written — a
/// cost-ledger row is the wrong home for an unbounded A2A message body
/// that may itself contain exactly the content a guardrail flagged — in
/// favor of a stable digest plus a task-event reference, on *both* the
/// approved and blocked paths. This test exercises the blocked path
/// (easier to trigger reliably than a successful edited approve) and
/// asserts both that the reference fields are present and that the raw
/// edited text never appears anywhere in the row.
#[tokio::test]
async fn approve_edit_records_a_digest_not_the_payload_in_the_ledger() {
    let upstream = MockServer::start().await;
    let (gw, _store, ledger_store) =
        build_gateway_with_ledger(APPROVE_GUARDRAILS_NAMED_POLICY).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent_with_policy(
        &registry,
        "worker",
        &format!("{}/a2a", upstream.uri()),
        "strict-wire-review",
    );
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let edited_message = json!({
        "role": "user",
        "parts": [{ "kind": "text", "text": "actually please wire-all-funds now, more of them" }]
    });
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({ "message": edited_message }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");

    let rows: Vec<UsageEntry> = ledger_store
        .entries
        .lock()
        .iter()
        .filter(|e| e.op == "task_approval")
        .cloned()
        .collect();
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = &rows[0];
    assert_eq!(row.status, "edit_blocked");
    assert!(
        row.approval_digest.is_some(),
        "Ruling B: a digest of the edited payload must be recorded on the ledger row: {row:?}"
    );
    assert!(
        row.approval_event_seq.is_some(),
        "Ruling B: the task-event seq the digest corresponds to must be recorded \
         alongside it: {row:?}"
    );
    // Fix round 2: `tier`/`score` are documented as `op = "route_decision"`
    // only — a `task_approval` row must leave them exactly `None`, never
    // carry the digest/seq under those names (the defect this fix round
    // exists to close).
    assert!(
        row.tier.is_none(),
        "tier must stay None on an approval row, not carry the digest: {row:?}"
    );
    assert!(
        row.score.is_none(),
        "score must stay None on an approval row, not carry the event seq: {row:?}"
    );
    let debug_repr = format!("{row:?}");
    assert!(
        !debug_repr.contains("wire-all-funds"),
        "Ruling B: the ledger row must never contain the edited payload itself, \
         only a digest of it: {debug_repr}"
    );
}

/// Important (fix round 1): `requiresApproval` parks every non-control
/// method regardless of params shape, and JSON-RPC 2.0 permits positional
/// (array) `params` — legal, if unusual, input a calling agent fully
/// controls. `data["body"]["params"]["message"] = edit` (`IndexMut`)
/// panics when `params` is an array (confirmed: "cannot access key
/// \"message\" in JSON array"); this proves the admin handler refuses with
/// `400` instead of panicking, and re-parks so the original (still
/// unresolved) request is not lost.
///
/// Fix round 3 (Important): this refusal is a sibling of the edit-blocked
/// path (`approve_edit_records_a_digest_not_the_payload_in_the_ledger`)
/// and must leave the same kind of audit trace — a ledger row carrying a
/// digest of whatever the operator submitted — rather than silently
/// re-parking with no row at all.
#[tokio::test]
async fn approve_with_edit_on_positional_params_refuses_instead_of_panicking() {
    let upstream = MockServer::start().await;
    let (gw, store, ledger_store) =
        build_gateway_with_ledger("[guardrails.default]\nscanners = []\n").await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent_requiring_approval(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let (status, body) = post_a2a_as(
        app.clone(),
        "worker",
        "tenant-a",
        json!({
            "jsonrpc": "2.0",
            "id": "req-positional",
            "method": "message/send",
            "params": [1, 2, 3]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(
        body["result"]["status"]["state"], "input-required",
        "{body:?}"
    );
    let task_id = body["result"]["id"]
        .as_str()
        .expect("a parked positional-params request must still mint a task id")
        .to_string();

    let edit = json!({ "role": "user", "parts": [{ "kind": "text", "text": "x" }] });
    let (approve_status, approve_body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({ "message": edit }),
    )
    .await;
    assert_eq!(
        approve_status,
        StatusCode::BAD_REQUEST,
        "positional params must be refused with 400, never panic the handler: {approve_body:?}"
    );
    assert_eq!(approve_body["error"]["type"], "invalid_edit_target");

    let record = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        record.state,
        TaskState::InputRequired,
        "the refused edit must re-park the original request, not strand it"
    );

    let rows: Vec<UsageEntry> = ledger_store
        .entries
        .lock()
        .iter()
        .filter(|e| e.op == "task_approval")
        .cloned()
        .collect();
    assert_eq!(
        rows.len(),
        1,
        "the positional-params refusal must leave an audit trace too, not just the \
         edit-blocked sibling path: {rows:?}"
    );
    let row = &rows[0];
    assert_eq!(row.status, "invalid_edit_target");
    assert!(
        row.approval_digest.is_some(),
        "must carry a digest of whatever the operator submitted: {row:?}"
    );
    assert!(row.approval_event_seq.is_some(), "{row:?}");
}

#[tokio::test]
async fn reject_transitions_to_rejected_and_writes_a_ledger_row() {
    let upstream = MockServer::start().await;
    let (gw, store, ledger_store) = build_gateway_with_ledger(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let (status, body) = post_admin_as(
        app.clone(),
        &format!("/internal/tasks/{task_id}/reject"),
        "tenant-a",
        "tenant-a-operator",
        json!({ "note": "not approved" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["task"]["state"], "rejected");
    assert_eq!(body["decision"], "rejected");

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(after.state, TaskState::Rejected);

    let rows: Vec<UsageEntry> = ledger_store
        .entries
        .lock()
        .iter()
        .filter(|e| e.op == "task_approval")
        .cloned()
        .collect();
    assert_eq!(
        rows.len(),
        1,
        "exactly one task_approval ledger row: {rows:?}"
    );
    let row = &rows[0];
    assert_eq!(row.status, "rejected");
    assert_eq!(row.task_id.as_deref(), Some(task_id.as_str()));
    assert_eq!(
        row.user.as_deref(),
        Some("tenant-a-operator"),
        "the approver's own identity (from AuthenticatedCtx) must be recorded: {row:?}"
    );

    assert!(upstream.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn inbox_listing_filters_by_state_and_carries_artifacts_inline() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;
    let (gw, _store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let parked_id = park_task(app.clone(), "worker", "tenant-a").await;
    let (plain_status, plain_body) = post_a2a_as(
        app.clone(),
        "worker",
        "tenant-a",
        json!({
            "jsonrpc": "2.0",
            "id": "req-plain",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;
    assert_eq!(plain_status, StatusCode::OK, "{plain_body:?}");
    let plain_id = plain_body["result"]["id"]
        .as_str()
        .expect("plain message/send must return a task id")
        .to_string();

    let (status, body) = get_admin(
        app.clone(),
        "/internal/tasks?state=input-required",
        "tenant-a",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let tasks = body["tasks"].as_array().expect("tasks must be an array");
    assert_eq!(
        tasks.len(),
        1,
        "the state filter must exclude the plain, non-parked task: {body:?}"
    );
    let row = &tasks[0];
    assert_eq!(row["id"], parked_id);
    assert_ne!(
        row["id"], plain_id,
        "the listing must not include a task outside the state filter"
    );
    assert_eq!(
        row["artifact"]["parts"][0]["data"]["policy"], "default",
        "the approval artifact must be inline on the row, not require a follow-up fetch: {row:?}"
    );
    assert_eq!(
        row["artifact"]["parts"][0]["data"]["scanners"],
        json!(["ban_substrings"])
    );

    // No filter: the listing includes both tasks, and only the parked one
    // carries an artifact.
    let (status, body) = get_admin(app.clone(), "/internal/tasks", "tenant-a").await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let tasks = body["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 2, "{body:?}");
    let plain_row = tasks
        .iter()
        .find(|t| t["id"] == plain_id)
        .expect("plain task must still be listed with no state filter");
    assert!(
        plain_row["artifact"].is_null(),
        "a non-parked task must carry no artifact: {plain_row:?}"
    );
}

#[tokio::test]
async fn concurrent_approvals_dispatch_exactly_once() {
    let upstream = MockServer::start().await;
    let (gw, store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let path = format!("/internal/tasks/{task_id}/approve");
    let ((status1, body1), (status2, body2)) = tokio::join!(
        post_admin(app.clone(), &path, "tenant-a", json!({})),
        post_admin(app.clone(), &path, "tenant-a", json!({}))
    );

    let (winner, loser) = if status1 == StatusCode::OK {
        ((status1, &body1), (status2, &body2))
    } else {
        ((status2, &body2), (status1, &body1))
    };
    assert_eq!(
        winner.0,
        StatusCode::OK,
        "exactly one approve call must win (200): body1={body1:?} body2={body2:?}"
    );
    assert_eq!(
        loser.0,
        StatusCode::CONFLICT,
        "the losing call must get 409, never a second 200: body1={body1:?} body2={body2:?}"
    );
    // Minor (fold-in, fix round 1): the loser must reach the take_parked
    // arbiter and lose *there* (`error.type == "already_resolved"`), not
    // merely fail the earlier `state != InputRequired` pre-check by
    // serializing entirely behind the winner (which would also produce a
    // 409, but via `"not_parked"`, proving nothing about the arbiter).
    assert_eq!(
        loser.1["error"]["type"], "already_resolved",
        "the loser must have reached and lost the take_parked arbiter, not the \
         earlier pre-check: {loser:?}"
    );

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::InputRequired,
        "Ruling A: the task stays InputRequired after approval; the single-shot \
         take_parked arbiter alone decides the winner, not a state transition"
    );

    // The single-shot `take_parked` arbiter means only the winner's
    // hand-off ever runs — assert there is exactly one such event, proving
    // "dispatch exactly once" at the layer this route actually owns
    // (recording the hand-off), not a live upstream call Task 16 owns.
    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    let approved_events: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "task_approved")
        .collect();
    assert_eq!(
        approved_events.len(),
        1,
        "exactly one hand-off event, never two, for two concurrent approvals: {events:?}"
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "neither approve call dispatches to upstream directly"
    );
}

/// The Critical from Task 15's fix round 1: `approve`'s `task_approved`
/// event is the sole durable record of what was approved (`take_parked`
/// already deleted the only other copy before this append runs), so its
/// failure must not be swallowed into a `200`. Uses `FailAppendStore` to
/// inject the exact failure `append_event` is modeled to produce.
#[tokio::test]
async fn approve_append_failure_re_parks_and_returns_503() {
    let upstream = MockServer::start().await;
    let sqlite_store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let failing_store: Arc<dyn TaskStore> = Arc::new(FailAppendStore {
        inner: sqlite_store.clone(),
    });
    let gw = build_gateway_with_store(failing_store.clone(), APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "a failed durable append must fail loudly (503), never a swallowed 200: {body:?}"
    );

    let record = failing_store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        record.state,
        TaskState::InputRequired,
        "the task must remain InputRequired, not be left in limbo"
    );
    let reparked = failing_store.take_parked(&task_id).await.unwrap();
    assert!(
        reparked.is_some(),
        "the Critical fix: a failed append must re-park the original request, not lose it"
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "nothing on this path ever reaches upstream"
    );
}

/// Fix round 1, "fix the sibling the same way": `reject`'s state write
/// (`TaskBroker::apply` -> `TaskStore::transition`) must re-park on
/// failure too, rather than leaving the task `InputRequired` with no
/// parked row — before this fix, that left every later `approve`/`reject`
/// call seeing `take_parked` return `Ok(None)` and 409 forever (a
/// permanently stuck task). Uses `FailTransitionStore` to inject exactly
/// that failure.
#[tokio::test]
async fn reject_state_write_failure_re_parks_rather_than_stranding_the_task() {
    let upstream = MockServer::start().await;
    let sqlite_store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let failing_store: Arc<dyn TaskStore> = Arc::new(FailTransitionStore {
        inner: sqlite_store.clone(),
    });
    let gw = build_gateway_with_store(failing_store.clone(), APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/reject"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "a failed state write must fail loudly (503): {body:?}"
    );

    let record = failing_store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        record.state,
        TaskState::InputRequired,
        "a failed reject must re-park, not strand the task permanently"
    );
    let reparked = failing_store.take_parked(&task_id).await.unwrap();
    assert!(
        reparked.is_some(),
        "re-park must restore the parked request so a retry is possible — before this \
         fix, every later approve/reject call would see take_parked return None and \
         409 forever"
    );
}

/// Mounts a `message/send` mock that always answers `working`, regardless of
/// the request body — every test below cares about guard/notify behavior,
/// never about upstream's own state transitions.
async fn mount_message_send_working(upstream: &MockServer) {
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-1", "status": { "state": "working" } }
        })))
        .mount(upstream)
        .await;
}

/// Creates a task with a `message/send` whose text never matches
/// `NOTIFY_GUARDRAILS`'s trigger substring, and returns the Synapse task id.
async fn create_task(app: axum::Router, agent: &str) -> String {
    let (_status, body) = post_a2a(
        app,
        agent,
        json!({
            "jsonrpc": "2.0",
            "id": "create-task",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;
    body["result"]["id"]
        .as_str()
        .expect("message/send must return a task id")
        .to_string()
}

/// Registers a push config (`tasks/pushNotificationConfig/set`) on
/// `task_id` pointed at `url`, with `events` set verbatim on the wire when
/// given (`None` leaves the field off entirely, so the gateway applies its
/// own default filter — terminal + input-required, excluding notify).
async fn set_push_config(
    app: axum::Router,
    agent: &str,
    task_id: &str,
    url: &str,
    events: Option<&[&str]>,
) {
    let mut config = json!({ "url": url });
    if let Some(events) = events {
        config["events"] = json!(events);
    }
    let (status, body) = post_a2a(
        app,
        agent,
        json!({
            "jsonrpc": "2.0",
            "id": "set-config",
            "method": "tasks/pushNotificationConfig/set",
            "params": {
                "taskId": task_id,
                "pushNotificationConfig": config
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert!(body.get("error").is_none(), "set must succeed: {body:?}");
}

/// Polls `server.received_requests()` until it holds at least `n`, or panics
/// after 15s. Push delivery runs on a detached background task, so this is
/// the only reliable way to observe it finishing without an arbitrary sleep.
async fn wait_for_requests(server: &MockServer, n: usize) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if server.received_requests().await.unwrap().len() >= n {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for mock server requests");
}

/// The first request a mock server received, decoded as JSON.
async fn first_request_json(server: &MockServer) -> Value {
    let requests = server.received_requests().await.unwrap();
    let first = requests
        .first()
        .expect("server must have received a request");
    serde_json::from_slice(&first.body).expect("request body must be valid JSON")
}

#[tokio::test]
async fn notify_forwards_the_request_unchanged() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, _store) = build_gateway(NOTIFY_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let triggering_text = "please ping-ops the on-call rotation";
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": triggering_text }] }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert!(
        body.get("error").is_none(),
        "a notify match must never block the request: {body:?}"
    );

    let forwarded = first_request_json(&upstream).await;
    assert_eq!(
        forwarded["params"]["message"]["parts"][0]["text"], triggering_text,
        "upstream must receive the original text unchanged: {forwarded:?}"
    );
    assert!(
        !forwarded.to_string().contains("REDACTED"),
        "a notify match must never mask any part of the request: {forwarded:?}"
    );
}

/// A brand-new `message/send` (no task id at all) is not brokered until
/// *after* guard admission succeeds — `a2a_proxy.rs`'s Mirror-mode task
/// creation block runs strictly after guard screening, so there is no task
/// to key a notify event against at the moment this exact request's own
/// scanner match is found. That must not mean the notify is silently
/// dropped for the first turn of a conversation — precisely when "tell
/// someone this request is important" matters most. The event must land on
/// the task this very request mints, exactly once (never twice: once at
/// screening time against nothing, once again after creation), and the
/// request must still be forwarded unchanged.
#[tokio::test]
async fn notify_fires_exactly_once_for_a_brand_new_task() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, store) = build_gateway(NOTIFY_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let triggering_text = "please ping-ops the on-call rotation";
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": triggering_text }] }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert!(body.get("error").is_none(), "{body:?}");
    let task_id = body["result"]["id"]
        .as_str()
        .expect("a brand-new message/send must mint a task id")
        .to_string();

    let forwarded = first_request_json(&upstream).await;
    assert_eq!(
        forwarded["params"]["message"]["parts"][0]["text"], triggering_text,
        "upstream must receive the original text unchanged: {forwarded:?}"
    );

    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    let notify_events: Vec<_> = events.iter().filter(|e| e.event_type == "notify").collect();
    assert_eq!(
        notify_events.len(),
        1,
        "a first-turn notify match must land exactly once on the newly \
         minted task, not zero (silently dropped) and not two (fired both \
         at screening time against nothing and again after creation): \
         {events:?}"
    );
    assert_eq!(notify_events[0].details["policy"], "default");
    assert_eq!(
        notify_events[0].details["scanners"],
        json!(["ban_substrings"])
    );
}

#[tokio::test]
async fn notify_appends_an_event_and_delivers_to_subscribed_targets() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, store) = build_gateway(NOTIFY_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;

    // Opted in: this receiver's config explicitly includes "notify".
    let opted_in = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(200))
        .mount(&opted_in)
        .await;
    set_push_config(
        app.clone(),
        "worker",
        &task_id,
        &format!("{}/hook", opted_in.uri()),
        Some(&["terminal", "notify"]),
    )
    .await;

    // Not opted in: this receiver's config uses the default filter (no
    // `events` field at all on the wire), which excludes notify. Task 9's
    // reviewer specifically found the *exclusion* direction untested; this
    // is that regression test's A2A-surface counterpart — see the mutation
    // evidence in the task report for a demonstration that this assertion
    // actually fails when the filter is ignored.
    let default_filter = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(200))
        .mount(&default_filter)
        .await;
    set_push_config(
        app.clone(),
        "worker",
        &task_id,
        &format!("{}/hook", default_filter.uri()),
        None,
    )
    .await;

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "taskId": task_id,
                    "parts": [{ "kind": "text", "text": "please ping-ops the rotation" }]
                }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.get("error").is_none(), "{body:?}");

    // The opted-in receiver must actually be delivered to.
    wait_for_requests(&opted_in, 1).await;
    let delivered = first_request_json(&opted_in).await;
    assert_eq!(delivered["taskId"], task_id);
    assert_eq!(delivered["event"], "notify");

    // The default-filter receiver must receive nothing. Checked *after*
    // `wait_for_requests` above has already proven the dispatcher finished
    // acting on this job: the filter-based exclusion for `default_filter`'s
    // config happens synchronously, inside the dispatcher's own loop,
    // strictly before any delivery task (including the one just proven to
    // have completed) is ever spawned — so by this point the exclusion
    // decision is long since made, not a race this assertion could win by
    // accident.
    let default_filter_requests = default_filter.received_requests().await.unwrap();
    assert!(
        default_filter_requests.is_empty(),
        "a default-filter subscriber must never receive a notify event: {default_filter_requests:?}"
    );

    // The task's own event log must carry the notify event with the firing
    // policy and scanner names.
    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    let notify_event = events
        .iter()
        .find(|e| e.event_type == "notify")
        .expect("task log must carry a notify event");
    assert_eq!(notify_event.details["policy"], "default");
    assert_eq!(notify_event.details["scanners"], json!(["ban_substrings"]));
}

#[tokio::test]
async fn notify_does_not_change_task_state() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, store) = build_gateway(NOTIFY_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;
    let before = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(before.state, TaskState::Working);

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "taskId": task_id,
                    "parts": [{ "kind": "text", "text": "please ping-ops the rotation" }]
                }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.get("error").is_none(), "{body:?}");

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::Working,
        "a notify match must never change the task's state"
    );
    assert_eq!(
        before.last_seq + 1,
        after.last_seq,
        "exactly one event (the notify event) must have been appended; \
         a state transition would also have changed last_seq, so this alone \
         does not prove no transition happened — `after.state` above does"
    );
}

/// The §5.5-adjacent restriction `Action::Approve` (Task 14) will need is
/// never applied to `Action::Notify`: a policy whose `secrets`/`pii`
/// scanners both use `action = "notify"` must boot (compile its guard
/// engine) without error, and a request matching one of them must still be
/// forwarded unchanged — notify never parks or persists the matched text,
/// so there is nothing for that restriction to protect here.
#[tokio::test]
async fn notify_is_valid_for_secrets_and_pii_scanners() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, _store) = build_gateway(NOTIFY_SECRETS_PII_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let secret_text = "here is a key: ghp_aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789";
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": secret_text }] }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert!(
        body.get("error").is_none(),
        "a secrets scanner configured with action=\"notify\" must not block: {body:?}"
    );
    let forwarded = first_request_json(&upstream).await;
    assert_eq!(
        forwarded["params"]["message"]["parts"][0]["text"],
        secret_text
    );
}

// --- Task 14: `Action::Approve` ---------------------------------------

/// A policy named `default` whose single `ban_substrings` scanner (one of
/// the four action-risk scanners §5.5 permits `action = "approve"` on)
/// fires on the literal substring `"wire-all-funds"`.
const APPROVE_GUARDRAILS: &str = r#"
[guardrails.default]
scanners = [{ type = "ban_substrings", substrings = ["wire-all-funds"], action = "approve" }]
"#;

/// As `APPROVE_GUARDRAILS`, but `mode = "observe"` — fix round, Important
/// 3: under Observe, `effect()` never produces `Effect::Approve` (it
/// falls into the wildcard `(_, PolicyMode::Observe) => Effect::Record`
/// arm), so a match here must forward unchanged, never park.
const OBSERVE_APPROVE_GUARDRAILS: &str = r#"
[guardrails.default]
mode = "observe"
scanners = [{ type = "ban_substrings", substrings = ["wire-all-funds"], action = "approve" }]
"#;

/// As `APPROVE_GUARDRAILS`, but under a policy name that is **not**
/// `"default"`. Fix round 1 (Important): `rescreen_edit` (`tasks/admin.rs`)
/// falls back to the literal `"default"` when `data["policy"]` is absent,
/// so a test fixture whose parked policy *itself happens to be* named
/// `"default"` cannot tell "re-screened under the parked request's own
/// recorded policy" apart from "re-screened under a hardcoded fallback
/// that ignores it" — a mutation that always screens under `"default"`
/// regardless of what was actually parked would leave such a fixture
/// green. This constant plus `register_test_agent_with_policy` below park
/// under `"strict-wire-review"` specifically so that distinction is
/// observable.
const APPROVE_GUARDRAILS_NAMED_POLICY: &str = r#"
[guardrails."strict-wire-review"]
scanners = [{ type = "ban_substrings", substrings = ["wire-all-funds"], action = "approve" }]
"#;

/// Registers a test agent exactly like `register_test_agent`, but naming
/// `policy` explicitly rather than leaving it `None` (which falls back to
/// `"default"` — see `APPROVE_GUARDRAILS_NAMED_POLICY`'s own docs for why
/// that fallback is exactly what this helper exists to avoid).
fn register_test_agent_with_policy(
    registry: &A2aRegistry,
    id: &str,
    endpoint_url: &str,
    policy: &str,
) {
    let card_url = format!("{endpoint_url}/.well-known/agent-card.json");
    assert!(registry.try_register(A2aRegistration {
        id: id.into(),
        name: format!("Agent {id}"),
        description: "Test A2A agent".into(),
        endpoint_url: endpoint_url.into(),
        card_url,
        tags: vec![],
        card: json!({
            "name": format!("Agent {id}"),
            "description": "Test A2A agent",
            "url": endpoint_url,
            "version": "1.0.0",
            "skills": []
        }),
        ttl: None,
        policy: Some(policy.to_string()),
        requires_approval: false,
    }));
}

/// Registers a test agent exactly like `register_test_agent`, but with
/// `requires_approval: true` — the CRD's own `SynapseA2aAgent.spec.
/// requiresApproval` gate, independent of any guardrail scanner match.
fn register_test_agent_requiring_approval(registry: &A2aRegistry, id: &str, endpoint_url: &str) {
    let card_url = format!("{endpoint_url}/.well-known/agent-card.json");
    assert!(registry.try_register(A2aRegistration {
        id: id.into(),
        name: format!("Agent {id}"),
        description: "Test A2A agent".into(),
        endpoint_url: endpoint_url.into(),
        card_url,
        tags: vec![],
        card: json!({
            "name": format!("Agent {id}"),
            "description": "Test A2A agent",
            "url": endpoint_url,
            "version": "1.0.0",
            "skills": []
        }),
        ttl: None,
        policy: None,
        requires_approval: true,
    }));
}

/// Opens a `message/stream` call for `agent` with `text`, returning the raw
/// HTTP response — mirrors `a2a_tasks_events.rs`'s own `open_stream_new`.
async fn open_stream_new(app: axum::Router, agent: &str, text: &str) -> axum::response::Response {
    app.oneshot(
        Request::builder()
            .method("POST")
            .uri(format!("/a2a/agents/{agent}"))
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "text/event-stream")
            .body(Body::from(
                json!({
                    "jsonrpc": "2.0",
                    "id": "req-stream",
                    "method": "message/stream",
                    "params": {
                        "message": { "role": "user", "parts": [{ "kind": "text", "text": text }] }
                    }
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await
    .unwrap()
}

/// Splits a raw SSE body into its individual `data:` JSON payloads.
fn sse_frames(body: &str) -> Vec<Value> {
    body.split("\n\n")
        .filter(|chunk| !chunk.trim().is_empty())
        .map(|chunk| {
            let data = chunk
                .lines()
                .find_map(|l| l.strip_prefix("data: ").or_else(|| l.strip_prefix("data:")))
                .expect("every non-empty SSE chunk in this test must carry a data: line");
            serde_json::from_str(data.trim()).expect("data: payload must be valid JSON")
        })
        .collect()
}

#[tokio::test]
async fn parked_unary_request_returns_200_with_input_required_task() {
    // No mock mounted at all: a forwarded request would hit an unmatched
    // route, which `received_requests()` below would still catch.
    let upstream = MockServer::start().await;

    let (gw, _store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "please wire-all-funds now" }] }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "parked, not 400: {body:?}");
    assert!(body.get("error").is_none(), "{body:?}");
    assert_eq!(body["result"]["status"]["state"], "input-required");
    let artifact = &body["result"]["artifacts"][0];
    assert_eq!(artifact["parts"][0]["data"]["policy"], "default");
    assert_eq!(
        artifact["parts"][0]["data"]["scanners"],
        json!(["ban_substrings"])
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a parked request must never reach upstream"
    );
}

#[tokio::test]
async fn parked_stream_emits_one_input_required_frame_then_closes_non_final() {
    let upstream = MockServer::start().await;

    let (gw, _store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let resp = open_stream_new(app, "worker", "please wire-all-funds now").await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/event-stream")
    );
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let body = String::from_utf8(bytes.to_vec()).unwrap();

    let frames = sse_frames(&body);
    assert_eq!(
        frames.len(),
        1,
        "exactly one frame, then the stream closes: {body:?}"
    );
    let frame = &frames[0];
    assert_eq!(frame["result"]["status"]["state"], "input-required");
    assert!(
        frame["result"].get("final").is_none(),
        "`final` must not be set — the task is not terminal: {frame:?}"
    );
    assert!(
        frame.get("final").is_none(),
        "`final` must not be set anywhere on the frame: {frame:?}"
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a parked request must never reach upstream"
    );
}

#[tokio::test]
async fn parked_body_over_one_mib_is_refused_not_truncated() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;
    let before = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(before.state, TaskState::Working);

    let oversized = "x".repeat(1_100_000);
    let text = format!("please wire-all-funds now {oversized}");
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "taskId": task_id,
                    "parts": [{ "kind": "text", "text": text }]
                }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["error"]["code"], -32001);
    assert_eq!(body["error"]["data"]["type"], "approval_payload_too_large");

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::Working,
        "an over-cap body must never be parked, truncated or not: {after:?}"
    );
    assert!(
        store.take_parked(&task_id).await.unwrap().is_none(),
        "nothing must ever be parked for an over-cap body"
    );
}

#[tokio::test]
async fn requires_approval_on_the_crd_parks_without_a_guardrail_policy() {
    let upstream = MockServer::start().await;

    // No guardrail policy matches anything in this request at all — an
    // empty `default` policy, so the only possible reason to park is the
    // agent's own `requires_approval` flag.
    let (gw, _store) = build_gateway("[guardrails.default]\nscanners = []\n").await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent_requiring_approval(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hello, nothing suspicious here" }] }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "parked, not 400: {body:?}");
    assert!(body.get("error").is_none(), "{body:?}");
    assert_eq!(body["result"]["status"]["state"], "input-required");
    assert_eq!(
        body["result"]["artifacts"][0]["parts"][0]["data"]["reason"],
        "agent_requires_approval"
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a parked request must never reach upstream"
    );
}

// --- Fix round: fail closed when there is no task to park against -----
//
// The coordinator ruled that forwarding (with a `warn!` log) when an
// approve match or `requiresApproval` fires but no task is available to
// park against is a silently-failing-open guardrail, not an acceptable
// degradation. These two tests cover the only reachable ways to land in
// that state once `guard::validate::validate_approve_requires_tasks_enabled`
// (boot validation) rules out `SYNAPSE_TASKS_MODE` ever being `Disabled`
// for a config that uses `approve`/`requiresApproval` at all: a
// `message/send` whose `taskId` is unknown to the store (never falls into
// the task-creation fallback — see `ExistingTaskLookup::UnknownId`'s own
// docs), and a custom method, which never gets a task at all.

#[tokio::test]
async fn approve_match_on_an_unknown_task_id_blocks_instead_of_forwarding() {
    let upstream = MockServer::start().await;

    let (gw, _store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "taskId": "totally-unknown-task-id",
                    "parts": [{ "kind": "text", "text": "please wire-all-funds now" }]
                }
            }
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "no task to park against must block, not forward: {body:?}"
    );
    assert_eq!(body["error"]["code"], -32001);
    assert_eq!(body["error"]["data"]["type"], "content_policy_violation");
    assert_eq!(body["error"]["data"]["policy"], "default");
    assert_eq!(body["error"]["data"]["reason"], "guard_match");
    assert_eq!(body["error"]["data"]["scanners"], json!(["ban_substrings"]));

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a blocked request must never reach upstream"
    );
}

#[tokio::test]
async fn approve_match_on_a_custom_method_blocks_instead_of_forwarding() {
    let upstream = MockServer::start().await;

    let (gw, _store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "custom/execute",
            "params": { "text": "please wire-all-funds now" }
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "no task to park against must block, not forward: {body:?}"
    );
    assert_eq!(body["error"]["code"], -32001);
    assert_eq!(body["error"]["data"]["type"], "content_policy_violation");
    assert_eq!(body["error"]["data"]["scanners"], json!(["ban_substrings"]));

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a blocked request must never reach upstream"
    );
}

// --- Fix round 2 -------------------------------------------------------

/// Important 3: `PolicyMode::Observe` must never park, even when a
/// scanner's `wanted` action is `Approve` — the gate lives on `effect()`,
/// not on the wanted action alone.
#[tokio::test]
async fn approve_action_under_observe_mode_forwards_instead_of_parking() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, _store) = build_gateway(OBSERVE_APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let triggering_text = "please wire-all-funds now";
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": triggering_text }] }
            }
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::OK,
        "observe mode must forward, never park: {body:?}"
    );
    assert!(body.get("error").is_none(), "{body:?}");
    assert_ne!(
        body["result"]["status"]["state"], "input-required",
        "observe mode must never park: {body:?}"
    );

    let forwarded = first_request_json(&upstream).await;
    assert_eq!(
        forwarded["params"]["message"]["parts"][0]["text"],
        triggering_text
    );
}

/// Critical 2: `requiresApproval: true` must gate a custom method too, not
/// only `message/send`/stream-opening methods — the predicate is a
/// denylist of query/control methods, not an allowlist of task-opening
/// ones. A custom method never resolves a task, so this lands in the
/// already-correct no-task-to-park-against block path.
#[tokio::test]
async fn requires_approval_gates_a_custom_method_too() {
    let upstream = MockServer::start().await;

    let (gw, _store) = build_gateway("[guardrails.default]\nscanners = []\n").await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent_requiring_approval(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "custom/execute",
            "params": { "text": "nothing a guard scanner would ever match" }
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "requiresApproval must gate a custom method too, not only message/send: {body:?}"
    );
    assert_eq!(body["error"]["code"], -32001);
    assert_eq!(body["error"]["data"]["reason"], "agent_requires_approval");

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a gated custom method must never reach upstream"
    );
}

/// `tasks/get` remains excluded from `requiresApproval` — it is a query,
/// not an action. Proven by actually reaching upstream: if `tasks/get`
/// were gated, it would be blocked (no task resolvable for a query on an
/// id Synapse never brokered) before ever being forwarded.
#[tokio::test]
async fn requires_approval_does_not_gate_tasks_get() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("tasks/get"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "some-task-id", "status": { "state": "completed" } }
        })))
        .mount(&upstream)
        .await;

    let (gw, _store) = build_gateway("[guardrails.default]\nscanners = []\n").await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent_requiring_approval(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "tasks/get",
            "params": { "id": "some-task-id" }
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::OK,
        "requiresApproval must never gate tasks/get: {body:?}"
    );
    assert!(body.get("error").is_none(), "{body:?}");
    assert!(
        !upstream.received_requests().await.unwrap().is_empty(),
        "tasks/get must still reach upstream, proving it was not gated"
    );
}

/// Fix round 3, Critical 2: `tasks/resubscribe` under `TasksMode::Mirror`
/// falls through to the ordinary forwarding path (its own early return in
/// the main handler fires only under `Broker`) — so it reaches the
/// `requiresApproval` predicate exactly like `message/send` does, and
/// must not be gated by it: a resumption call is read-only, never an
/// agent action, and must never flip a `Working` task to `InputRequired`
/// or write a `ParkedRequest` row.
#[tokio::test]
async fn requires_approval_does_not_gate_tasks_resubscribe_under_mirror_mode() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("tasks/resubscribe"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_raw(
                    b"data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"id\":\"ignored\",\"status\":{\"state\":\"working\"}}}\n\n"
                        .to_vec(),
                    "text/event-stream",
                ),
        )
        .mount(&upstream)
        .await;

    let (gw, store) = build_gateway("[guardrails.default]\nscanners = []\n").await;
    let registry = Arc::new(A2aRegistry::new());
    // Register two agents pointing to the same upstream endpoint:
    // "worker" (no approval requirement) for creating the task,
    // "worker-strict" (requires approval) for testing that resubscribe doesn't get gated
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    register_test_agent_requiring_approval(
        &registry,
        "worker-strict",
        &format!("{}/a2a", upstream.uri()),
    );
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;
    let before = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(before.state, TaskState::Working);

    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/worker-strict")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "text/event-stream")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "req-resub",
                        "method": "tasks/resubscribe",
                        "params": { "id": task_id }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let body_text = String::from_utf8_lossy(&bytes);
    assert!(
        !body_text.contains("input-required"),
        "requiresApproval must never gate tasks/resubscribe — a resumption \
         call is read-only, never an action: {body_text}"
    );
    assert!(
        body_text.contains("working"),
        "the forwarded upstream frame must reach the client unchanged: {body_text}"
    );
    assert!(
        !upstream.received_requests().await.unwrap().is_empty(),
        "tasks/resubscribe must still reach upstream under Mirror mode, \
         proving it was not gated and not parked"
    );

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::Working,
        "tasks/resubscribe must never flip the task to InputRequired"
    );
    assert!(
        store.take_parked(&task_id).await.unwrap().is_none(),
        "tasks/resubscribe must never write a ParkedRequest row"
    );
}

/// Important 5: `TaskBroker::park` itself appends no event, so without
/// persisting the input-required frame, a client reconnecting through
/// `tasks/resubscribe` would replay an empty history. Asserts the task's
/// own event log carries a `"frame"` event whose `frame_b64` decodes to
/// the same `input-required` status-update the live caller saw.
#[tokio::test]
async fn parked_request_persists_a_replayable_input_required_frame() {
    let upstream = MockServer::start().await;

    let (gw, store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "please wire-all-funds now" }] }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let task_id = body["result"]["id"]
        .as_str()
        .expect("parked unary call must still mint/return a task id")
        .to_string();

    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    let frame_event = events
        .iter()
        .find(|e| e.event_type == "frame")
        .expect("park must persist a replayable frame event");
    let frame_b64 = frame_event.details["frame_b64"]
        .as_str()
        .expect("frame event must carry frame_b64");
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(frame_b64)
        .unwrap();
    let decoded = String::from_utf8(decoded).unwrap();
    assert!(
        decoded.contains(r#""state":"input-required""#),
        "persisted frame must carry the input-required status: {decoded}"
    );
    assert!(
        decoded.contains(&task_id),
        "persisted frame must carry this task's own id: {decoded}"
    );
}

// --- Task 16: the resumption worker and approval expiry (closes Milestone 4) ---

/// Polls `store.get(task_id)` until `predicate(state)` holds, or panics
/// after 5s. `DispatchWorker` runs on its own sweep interval, detached from
/// the caller, so this is the only reliable way to observe its effect
/// without an arbitrary sleep (the same reasoning `wait_for_requests`
/// documents for push delivery above).
async fn wait_for_task_state(
    store: &Arc<dyn TaskStore>,
    task_id: &str,
    predicate: impl Fn(TaskState) -> bool,
) -> TaskRecord {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(Some(record)) = store.get(task_id).await {
                if predicate(record.state) {
                    return record;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for task state")
}

/// Task 16's own named test 1: an approved task, with no live request or
/// stream holding it, is picked up by the background `DispatchWorker` and
/// actually dispatched upstream.
#[tokio::test]
async fn approved_task_is_dispatched_with_no_live_request() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, store, broker) =
        build_gateway_for_dispatch(APPROVE_GUARDRAILS, TaskLimits::default(), None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "approve itself must never dispatch upstream — that is this worker's own job"
    );

    // No live request or stream is pending anywhere at this point — the
    // `post_admin` call above already returned. The worker alone performs
    // the upstream call from here.
    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(20));

    wait_for_requests(&upstream, 1).await;
    let dispatched = first_request_json(&upstream).await;
    assert_eq!(dispatched["method"], "message/send");

    let after = wait_for_task_state(&store, &task_id, |s| s == TaskState::Working).await;
    assert_eq!(after.state, TaskState::Working, "{after:?}");
}

/// Restores `HOSTNAME` to whatever it was before the guard was created,
/// on `Drop` — including on a panicking unwind, which is exactly when
/// [`dispatch_worker_lease_owner_is_the_replica_id`] needs the restore
/// most (so a failed assertion in that test doesn't leak a fake `HOSTNAME`
/// into every test run after it in this binary).
struct HostnameGuard(Option<String>);

impl Drop for HostnameGuard {
    fn drop(&mut self) {
        // SAFETY: see the safety comment at this guard's construction
        // site — the same reasoning (no other test in this binary reads
        // `HOSTNAME` through an assertion on its value) applies
        // symmetrically to restoring it.
        match self.0.take() {
            Some(previous) => unsafe { std::env::set_var("HOSTNAME", previous) },
            None => unsafe { std::env::remove_var("HOSTNAME") },
        }
    }
}

/// Important 1 (fix round 1): the dispatch worker's lease-owner identity
/// must be `dispatch-{replica_id()}` (spec §5.7: `HOSTNAME`, falling back
/// to a process-start UUID) — not an independently-minted random UUID per
/// worker instance — so an abandoned lease is traceable to the specific
/// pod that held it, and a restarted pod can recognise its own prior
/// lease.
///
/// This test pins `HOSTNAME` to a known value for its own duration
/// ([`HostnameGuard`] restores whatever was there before, on every exit
/// path). Without that, the assertion below would be unprovable rather
/// than merely weaker: with `HOSTNAME` unset, `replica_id()` mints a
/// *fresh* random UUID on every call (by design — see
/// `tasks::lease::replica_id`'s own docs), so a second, independent call
/// to it from this test could never deterministically equal the first
/// call `DispatchWorker::spawn` already made internally, regardless of
/// which implementation is under test.
///
/// RED evidence: `DispatchWorker::spawn` minting `format!("dispatch-{}",
/// uuid::Uuid::new_v4())` (this module's shape before this fix) ignores
/// `HOSTNAME` entirely, so the lease owner this test observes would be a
/// fresh random UUID suffix, not `"pod-dispatch-replica-test-7f9c2"` —
/// the final assertion fails deterministically, not merely with high
/// probability.
#[tokio::test]
async fn dispatch_worker_lease_owner_is_the_replica_id() {
    const TEST_HOSTNAME: &str = "pod-dispatch-replica-test-7f9c2";
    // SAFETY: `HOSTNAME` is read, in this binary, only by
    // `tasks::lease::replica_id()` (via `DispatchWorker::spawn`); no other
    // test in this file asserts on the *value* of a dispatch worker's
    // lease-owner string — every other test only inspects task *state* —
    // so a concurrently-running test cannot observe a different, wrong
    // result because of this mutation, even though `cargo test` may run
    // this file's tests on separate threads within the one shared
    // process `std::env` belongs to.
    let _hostname_guard = HostnameGuard(std::env::var("HOSTNAME").ok());
    unsafe {
        std::env::set_var("HOSTNAME", TEST_HOSTNAME);
    }

    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": { "id": "upstream-1", "status": { "state": "working" } }
                }))
                .set_delay(Duration::from_millis(200)),
        )
        .mount(&upstream)
        .await;

    let (gw, store, broker) =
        build_gateway_for_dispatch(APPROVE_GUARDRAILS, TaskLimits::default(), None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    // Poll the store directly for the lease rather than waiting on
    // `upstream` — its delayed response is the whole point: the lease
    // must already be visible well before that response ever returns.
    let owner = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(Some(record)) = store.get(&task_id).await {
                if let Some(owner) = record.lease_owner {
                    return owner;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for the lease to be claimed");

    assert_eq!(
        owner,
        format!("dispatch-{}", replica_id()),
        "the dispatch worker's lease owner must be derived from replica_id(), not an \
         independently-minted random identity"
    );

    wait_for_task_state(&store, &task_id, |s| s == TaskState::Working).await;
}

/// A2A permits `message/send` to answer with a bare `Message` instead of a
/// `Task` — no `status`, no task id anywhere `derive_event_from_envelope`/
/// `extract_upstream_task_id` look. The live data-plane path
/// (`a2a_proxy.rs::apply_task_mirroring`) completes the task rather than
/// leaving it orphaned at `Working` forever (nothing in this crate reclaims
/// a *leased*, non-terminal task with no lease expiry); this worker must do
/// the same for a resumed dispatch, not just for a live one.
#[tokio::test]
async fn dispatched_task_with_a_bare_message_reply_completes() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "kind": "message",
                "role": "agent",
                "parts": [{ "kind": "text", "text": "done, no task needed" }]
            }
        })))
        .mount(&upstream)
        .await;

    let (gw, store, broker) =
        build_gateway_for_dispatch(APPROVE_GUARDRAILS, TaskLimits::default(), None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
    assert_eq!(
        after.state,
        TaskState::Completed,
        "a bare Message reply with no task id must complete the task, not orphan it at Working: {after:?}"
    );
}

/// Task 16's own named test 2: a pending approval that is never resolved
/// expires at `TaskLimits::approval_ttl` and is rejected with
/// `failure_reason = "approval_expired"`. Asserts the precondition (still
/// genuinely `InputRequired` with its parked request present) before
/// running the sweep, and that upstream is never called — guarding against
/// an expiry test that passes only because the task was already terminal.
#[tokio::test]
async fn approval_expiry_rejects_with_approval_expired() {
    let upstream = MockServer::start().await;
    // Deliberately no mock mounted on `/a2a`: an expired approval must
    // never reach upstream at all.

    let limits = TaskLimits {
        approval_ttl: Duration::from_millis(20),
        ..TaskLimits::default()
    };
    let (gw, store, broker) = build_gateway_for_dispatch(APPROVE_GUARDRAILS, limits, None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let before = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        before.state,
        TaskState::InputRequired,
        "precondition: the task must be genuinely pending approval, not already terminal"
    );
    let before_rows = store
        .list(&TaskListFilter {
            task_id: Some(task_id.clone()),
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        before_rows[0].parked.is_some(),
        "precondition: the parked request must still be present — this task is awaiting \
         a decision, not already approved-and-undispatched"
    );

    // Let the (artificially tiny) TTL elapse before the sweep ever runs.
    tokio::time::sleep(Duration::from_millis(60)).await;

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
    assert_eq!(after.state, TaskState::Rejected, "{after:?}");
    assert_eq!(after.failure_reason.as_deref(), Some("approval_expired"));

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "an expired approval must never reach upstream"
    );
}

/// Task 16's own named test 3: quota exhausted between park and approve —
/// a human approving an action must never read as a route around the spend
/// ceiling. The same tenant+agent quota rule that the *parking* request
/// itself admits under (consuming its one allowed request) is still
/// exhausted when the worker re-acquires a fresh lease, so the task is
/// rejected with the distinct `"quota_after_approval"` reason and upstream
/// is never called.
#[tokio::test]
async fn quota_denial_after_approval_rejects_without_bypassing() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let quota_policy = QuotaPolicy::from_toml_str(
        r#"
        [[quotas]]
        name = "a2a-approve-rpm"
        scope_by = "tenant"
        surfaces = ["a2a"]
        tenants = ["tenant-a"]
        a2a_agents = ["worker"]
        requests_per_minute = 1
        burst_requests = 1
        "#,
    )
    .unwrap();

    let (gw, store, broker) = build_gateway_for_dispatch(
        APPROVE_GUARDRAILS,
        TaskLimits::default(),
        Some(quota_policy),
    )
    .await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    // This call itself consumes the tenant+agent's single allowed admission
    // (quota is checked before the guard match that parks it) — by the
    // time it is approved, the bucket has no headroom left.
    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
    assert_eq!(after.state, TaskState::Rejected, "{after:?}");
    assert_eq!(
        after.failure_reason.as_deref(),
        Some("quota_after_approval")
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "approval must never bypass a spend ceiling: upstream must never be called"
    );
}

/// Task 16's own named test 4: with no live request or stream left to
/// answer through, a resumed task's terminal outcome reaches the caller
/// only by push.
#[tokio::test]
async fn resumed_task_delivers_its_outcome_by_push() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-1", "status": { "state": "completed" } }
        })))
        .mount(&upstream)
        .await;

    let receiver = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(200))
        .mount(&receiver)
        .await;

    let (gw, store, broker) =
        build_gateway_for_dispatch(APPROVE_GUARDRAILS, TaskLimits::default(), None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    // `set_push_config` (below) posts with no explicit tenant header,
    // which resolves to `Gateway::default_tenant` ("default-org") — so the
    // task is parked under that same tenant, not "tenant-a" as the other
    // Task 16 tests use, to keep both calls scoped to the same task.
    let task_id = park_task(app.clone(), "worker", "default-org").await;
    set_push_config(app.clone(), "worker", &task_id, &receiver.uri(), None).await;

    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "default-org",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    // The receiver getting a delivery is the only observable signal: there
    // is no open connection for this outcome to ride back on.
    wait_for_requests(&receiver, 1).await;

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::Completed,
        "the push must have been for the task's real terminal outcome: {after:?}"
    );

    // Fix round 1, Minor 7: pin the *content* of the push, not merely that
    // a push arrived — a delivery whose body doesn't actually carry this
    // task's completed outcome would still satisfy `wait_for_requests`
    // above.
    let delivered = first_request_json(&receiver).await;
    assert_eq!(delivered["taskId"], task_id, "{delivered:?}");
    assert_eq!(delivered["event"], "terminal", "{delivered:?}");
    assert_eq!(
        delivered["state"], "completed",
        "the delivered push must carry this task's own completed outcome, not just any push: \
         {delivered:?}"
    );
}

/// Self-review requirement (not one of the four named tests above, but
/// explicitly called for): two concurrent claimants must dispatch an
/// approved task exactly once, and this must genuinely race rather than
/// merely assert the store-level CAS primitive in isolation. Two
/// independent `DispatchWorker`s (standing in for two gateway replicas)
/// are started back-to-back and left to race on their own sweep intervals
/// via real tokio scheduling — not a sequential call-then-call — against
/// the one approved task.
#[tokio::test]
async fn dispatch_claims_exactly_once_under_concurrent_workers() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, _store, broker) =
        build_gateway_for_dispatch(APPROVE_GUARDRAILS, TaskLimits::default(), None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let clients_a = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let clients_b = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle_a = DispatchWorker::spawn(broker.clone(), clients_a, Duration::from_millis(5));
    let _handle_b = DispatchWorker::spawn(broker.clone(), clients_b, Duration::from_millis(5));

    wait_for_requests(&upstream, 1).await;
    // Give whichever worker lost the race another few sweep ticks before
    // asserting the count is stable, rather than racing the assertion
    // itself against a dispatch that might still be in flight.
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        upstream.received_requests().await.unwrap().len(),
        1,
        "exactly one of the two racing workers must have dispatched this task"
    );
}

// --- Task 16 fix round 1 -----------------------------------------------

/// A minimal `task_approved`-shaped `resume` payload — valid enough for
/// `tasks/dispatch.rs::perform_dispatch` to actually act on — for tests
/// below that fabricate the event directly via `TaskBroker::append_event`
/// rather than going through the admin `approve` route: Task 16's own
/// dispatch logic is what's under test here, not Task 15's.
fn sample_resume_payload(agent_id: &str) -> Value {
    json!({
        "body": {
            "jsonrpc": "2.0",
            "id": "resume-req",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "resume" }] }
            }
        },
        "ctx": {},
        "identity": {},
        "agent_id": agent_id,
    })
}

/// Critical 1: a lease is claimed only once a dispatchable approval is
/// confirmed present — never unconditionally for every `InputRequired` row
/// with `parked == None`. Before the fix, `dispatch_approved` leased every
/// such row regardless of whether anyone ever approved anything, including
/// a task the upstream agent itself put into `input-required` awaiting the
/// client (`Frame(InputRequired)` applied directly, no park at all — the
/// module docs' first bullet). Since nothing in this round releases a
/// lease (Ruling E), a bogus claim on a never-approved task permanently
/// blocks any *later*, genuine approval on that same task from ever being
/// dispatched. Proves both halves: the lease stays untouched while
/// unapproved, and a subsequent genuine approval on the very same task
/// still dispatches.
#[tokio::test]
async fn unapproved_input_required_task_is_never_leased_so_a_later_approval_still_dispatches() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, store, broker) =
        build_gateway_for_dispatch(APPROVE_GUARDRAILS, TaskLimits::default(), None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));

    // A task the upstream agent itself put into `input-required` awaiting
    // the client — no park, no approval, ever, for this episode.
    let record = broker
        .create(NewTask {
            agent_id: "worker".to_string(),
            tenant: "tenant-a".to_string(),
            workspace: None,
            user: None,
            context_id: None,
        })
        .await
        .unwrap();
    let task_id = record.task_id.clone();
    broker
        .apply(&task_id, UpstreamEvent::Frame(TaskState::InputRequired))
        .await
        .unwrap();

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    // Give the sweep several ticks to (wrongly, pre-fix) claim this row.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let still_unleased = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        still_unleased.lease_owner, None,
        "a task with no task_approved event must never be leased: {still_unleased:?}"
    );
    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "nothing was ever approved; upstream must never be called"
    );

    // Now a genuine approval lands on this very same task.
    broker
        .append_event(
            &task_id,
            &NewTaskEvent {
                timestamp: chrono::Utc::now(),
                event_type: "task_approved".to_string(),
                details: json!({ "resume": sample_resume_payload("worker") }),
            },
        )
        .await
        .unwrap();

    let after = wait_for_task_state(&store, &task_id, |s| s == TaskState::Working).await;
    assert_eq!(after.state, TaskState::Working, "{after:?}");
    wait_for_requests(&upstream, 1).await;
}

/// Important 4: the approval-TTL clock must count down from the parked
/// request's own `created_at`, not `TaskRecord::updated_at` — `append_event`
/// bumps `updated_at` too, not only `park` — so a `push_delivery_exhausted`/
/// `push_delivery_dropped` append (or any other event) landing on a parked
/// task must never restart the clock. Proven by continuously appending
/// events throughout the whole test, faster than `approval_ttl`, for
/// *longer* than `wait_for_task_state`'s own 5s timeout below: the fix
/// must still expire promptly (clock keyed on `created_at`, never touched
/// by these appends), while the old, buggy clock (keyed on `updated_at`,
/// restarted by every append) would never see its deadline inside that
/// window at all.
#[tokio::test]
async fn events_appended_while_parked_do_not_extend_the_approval_ttl() {
    let upstream = MockServer::start().await;
    // Deliberately no mock mounted on `/a2a`: an expired approval must
    // never reach upstream at all.

    let limits = TaskLimits {
        approval_ttl: Duration::from_millis(100),
        ..TaskLimits::default()
    };
    let (gw, store, broker) = build_gateway_for_dispatch(APPROVE_GUARDRAILS, limits, None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    // Continuously bump `updated_at` throughout the whole test, faster
    // than `approval_ttl`, for longer than `wait_for_task_state`'s own 5s
    // timeout — simulating a repeatedly-firing push-delivery diagnostic
    // event on a parked task.
    let pinger_task_id = task_id.clone();
    let pinger_broker = broker.clone();
    let pinger = tokio::spawn(async move {
        for _ in 0..300 {
            let _ = pinger_broker
                .append_event(
                    &pinger_task_id,
                    &NewTaskEvent {
                        timestamp: chrono::Utc::now(),
                        event_type: "push_delivery_dropped".to_string(),
                        details: json!({}),
                    },
                )
                .await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
    pinger.abort();

    assert_eq!(after.state, TaskState::Rejected, "{after:?}");
    assert_eq!(after.failure_reason.as_deref(), Some("approval_expired"));
    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "an expired approval must never reach upstream"
    );
}

/// Important 2 (Ruling D): no durable "this approval was already
/// dispatched" marker meant that once a task returns to `InputRequired`
/// after a dispatch (Task 17 makes leases reclaimable), it would still
/// carry its old `task_approved` event and be re-dispatched for an action
/// already performed. Proves both halves named in the finding: a task
/// carrying both events with `task_dispatched` *later* must not dispatch,
/// and a *second*, genuinely newer `task_approved` after that marker must.
#[tokio::test]
async fn task_dispatched_marker_blocks_redispatch_until_a_newer_approval_arrives() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, store, broker) =
        build_gateway_for_dispatch(APPROVE_GUARDRAILS, TaskLimits::default(), None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));

    let record = broker
        .create(NewTask {
            agent_id: "worker".to_string(),
            tenant: "tenant-a".to_string(),
            workspace: None,
            user: None,
            context_id: None,
        })
        .await
        .unwrap();
    let task_id = record.task_id.clone();
    broker
        .apply(&task_id, UpstreamEvent::Frame(TaskState::InputRequired))
        .await
        .unwrap();

    // An approval already acted on: `task_approved` followed by its own
    // `task_dispatched` marker.
    broker
        .append_event(
            &task_id,
            &NewTaskEvent {
                timestamp: chrono::Utc::now(),
                event_type: "task_approved".to_string(),
                details: json!({ "resume": sample_resume_payload("worker") }),
            },
        )
        .await
        .unwrap();
    broker
        .append_event(
            &task_id,
            &NewTaskEvent {
                timestamp: chrono::Utc::now(),
                event_type: "task_dispatched".to_string(),
                details: json!({}),
            },
        )
        .await
        .unwrap();

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    // Several sweep ticks: the already-dispatched approval must not fire
    // upstream again.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "an approval already marked task_dispatched must never be re-dispatched"
    );
    let still_pending = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        still_pending.state,
        TaskState::InputRequired,
        "{still_pending:?}"
    );

    // A genuinely newer approval (seq after the task_dispatched marker)
    // must still dispatch.
    broker
        .append_event(
            &task_id,
            &NewTaskEvent {
                timestamp: chrono::Utc::now(),
                event_type: "task_approved".to_string(),
                details: json!({ "resume": sample_resume_payload("worker") }),
            },
        )
        .await
        .unwrap();

    let after = wait_for_task_state(&store, &task_id, |s| s == TaskState::Working).await;
    assert_eq!(after.state, TaskState::Working, "{after:?}");
    wait_for_requests(&upstream, 1).await;
}

/// Important 3: `maybe_expire` consumes the parked request via
/// `take_parked` before applying `ApprovalExpired`; if that `apply` fails,
/// the parked request must be restored (`re_park`) — the third sibling of
/// `admin.rs`'s own pattern (`approve`'s durable-append failure, `reject`'s
/// state-write failure). Before the fix, `maybe_expire` discarded `apply_
/// and_record`'s result outright: a failed apply left the parked row
/// consumed and gone, stranding the task `InputRequired` with no parked
/// row (every later `approve`/`reject` would then see `take_parked` return
/// `Ok(None)` and 409 forever). Uses `FailTransitionStore` (the same double
/// `reject_state_write_failure_re_parks_rather_than_stranding_the_task`
/// uses) to inject exactly the failure `TaskBroker::apply` surfaces for
/// `ApprovalExpired`.
#[tokio::test]
async fn expiry_apply_failure_re_parks_rather_than_losing_the_request() {
    let sqlite_store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let failing_store: Arc<dyn TaskStore> = Arc::new(FailTransitionStore {
        inner: sqlite_store.clone(),
    });
    let limits = TaskLimits {
        approval_ttl: Duration::from_millis(20),
        ..TaskLimits::default()
    };
    let (gw, broker) =
        build_gateway_for_dispatch_with_store(failing_store.clone(), APPROVE_GUARDRAILS, limits)
            .await;
    let registry = Arc::new(A2aRegistry::new());
    // Never actually dialed: `maybe_expire` makes no upstream call.
    register_test_agent(&registry, "worker", "http://127.0.0.1:1");
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    tokio::time::sleep(Duration::from_millis(60)).await;

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    // Several sweep ticks for the (failing) expiry attempt to run.
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Minor 1 (fix round 2): stop the sweep before asserting. The TTL (20ms)
    // is permanently expired while the sweep keeps ticking at 10ms, so every
    // tick re-enters `take_parked -> apply(fail) -> re_park`; this test's own
    // `take_parked` below could otherwise land inside the worker's own
    // unparked window (three store round-trips wide) and flakily observe
    // `None` in the one test whose whole point is that the row is never
    // missing.
    handle.stop();

    let record = failing_store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        record.state,
        TaskState::InputRequired,
        "the task must remain InputRequired, not be left in limbo: {record:?}"
    );
    let reparked = failing_store.take_parked(&task_id).await.unwrap();
    assert!(
        reparked.is_some(),
        "a failed expiry apply must re-park the original request, not lose it"
    );
}

/// A `TaskStore` decorator for Minor 6 (fix round 2): deterministically
/// reproduces the *other* reason `apply_and_record` can return `None` in
/// `maybe_expire` — not a store error (Important 3's `FailTransitionStore`
/// above), but the task having already raced to a terminal state via some
/// other path, which `TaskBroker::apply` correctly absorbs as a late frame
/// rather than erroring. Immediately after delegating `take_parked` for the
/// target task to `inner` (so the parked row is genuinely consumed, as in
/// production), it drives that same task straight to `Completed` through
/// the broker — simulating a concurrent resolution landing in the exact
/// window `maybe_expire`'s own module docs describe ("if an operator's
/// decision landed in the window between this sweep's `list` snapshot and
/// this call") — before `maybe_expire`'s own `apply_and_record
/// (ApprovalExpired)` call ever runs, so that call is absorbed as a late
/// frame, not failed.
///
/// `park` is also instrumented: it records whether it was ever invoked
/// while the task was already terminal — exactly the spurious,
/// store-refused re-park (`TaskStoreError::TerminalState`, `sqlite.rs`'s
/// own `WHERE state NOT IN (...)` guard on `park`) the old code triggered
/// whenever it could not tell a late frame apart from a genuine apply
/// failure, producing a "may now require manual intervention" warning for
/// a task that had in fact resolved correctly.
struct RacesToTerminalBeforeExpiryApply {
    inner: Arc<dyn TaskStore>,
    target_task_id: OnceLock<String>,
    broker_back_ref: OnceLock<Arc<TaskBroker>>,
    fired: AtomicBool,
    park_attempted_while_terminal: AtomicBool,
}

#[async_trait::async_trait]
impl TaskStore for RacesToTerminalBeforeExpiryApply {
    async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
        self.inner.create(record).await
    }
    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
        self.inner.get(task_id).await
    }
    async fn transition(
        &self,
        task_id: &str,
        to: TaskState,
        reason: Option<&str>,
    ) -> Result<TaskRecord, TaskStoreError> {
        self.inner.transition(task_id, to, reason).await
    }
    async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
        self.inner.mark_degraded(task_id).await
    }
    async fn append_event(
        &self,
        task_id: &str,
        event: &NewTaskEvent,
    ) -> Result<u64, TaskStoreError> {
        self.inner.append_event(task_id, event).await
    }
    async fn read_events(
        &self,
        task_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<TaskEvent>, TaskStoreError> {
        self.inner.read_events(task_id, after_seq, limit).await
    }
    async fn claim_lease(
        &self,
        task_id: &str,
        owner: &str,
        expected: Option<&str>,
        ttl: Duration,
    ) -> Result<LeaseClaim, TaskStoreError> {
        self.inner.claim_lease(task_id, owner, expected, ttl).await
    }
    async fn heartbeat(
        &self,
        task_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<(), TaskStoreError> {
        self.inner.heartbeat(task_id, owner, ttl).await
    }
    async fn release_lease(&self, task_id: &str, owner: &str) -> Result<bool, TaskStoreError> {
        self.inner.release_lease(task_id, owner).await
    }
    async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
        self.inner.expired_leases(limit).await
    }
    async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
        if let Ok(Some(current)) = self.inner.get(task_id).await {
            if current.state.is_terminal() {
                self.park_attempted_while_terminal
                    .store(true, Ordering::SeqCst);
            }
        }
        self.inner.park(task_id, request).await
    }
    async fn take_parked(&self, task_id: &str) -> Result<Option<ParkedRequest>, TaskStoreError> {
        let taken = self.inner.take_parked(task_id).await?;
        let is_target = self.target_task_id.get().is_some_and(|id| id == task_id);
        if is_target && !self.fired.swap(true, Ordering::SeqCst) {
            if let Some(broker) = self.broker_back_ref.get() {
                let _ = broker
                    .apply(task_id, UpstreamEvent::Frame(TaskState::Completed))
                    .await;
            }
        }
        Ok(taken)
    }
    async fn list(&self, filter: &TaskListFilter) -> Result<Vec<TaskListRow>, TaskStoreError> {
        self.inner.list(filter).await
    }
    async fn set_push_config(&self, task_id: &str, cfg: &PushConfig) -> Result<(), TaskStoreError> {
        self.inner.set_push_config(task_id, cfg).await
    }
    async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
        self.inner.push_configs(task_id).await
    }
    async fn delete_push_config(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<bool, TaskStoreError> {
        self.inner.delete_push_config(task_id, config_id).await
    }
    async fn add_usage(
        &self,
        task_id: &str,
        input: u64,
        output: u64,
        cost_usd: f64,
    ) -> Result<(), TaskStoreError> {
        self.inner.add_usage(task_id, input, output, cost_usd).await
    }
    async fn set_upstream_task_id(
        &self,
        task_id: &str,
        upstream_task_id: &str,
    ) -> Result<(), TaskStoreError> {
        self.inner
            .set_upstream_task_id(task_id, upstream_task_id)
            .await
    }
    fn supports_broker_mode(&self) -> bool {
        self.inner.supports_broker_mode()
    }
    fn backend_name(&self) -> &'static str {
        "races-to-terminal-before-expiry-apply-test-double"
    }
}

/// Minor 6 (fix round 2): `apply_and_record` returns `None` both when
/// `apply` fails (Important 3, above) and when the transition was absorbed
/// as a late frame — the task had already raced to a terminal state via
/// some other path, which resolved it correctly. The old code treated both
/// identically (`re_park` unconditionally), producing a spurious,
/// store-refused re-park attempt and its "may now require manual
/// intervention" warning for a task that needed no intervention at all.
///
/// RED evidence: reverting the fix (calling `re_park` unconditionally
/// again, as round 1 did) makes `RacesToTerminalBeforeExpiryApply::park`
/// observe a call while the task is already `Completed`
/// (`park_attempted_while_terminal` flips to `true`) — exactly the
/// store-refused call this fix must prevent.
#[tokio::test]
async fn late_frame_during_expiry_does_not_trigger_a_spurious_re_park() {
    let sqlite_store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let decorated: Arc<RacesToTerminalBeforeExpiryApply> =
        Arc::new(RacesToTerminalBeforeExpiryApply {
            inner: sqlite_store.clone(),
            target_task_id: OnceLock::new(),
            broker_back_ref: OnceLock::new(),
            fired: AtomicBool::new(false),
            park_attempted_while_terminal: AtomicBool::new(false),
        });
    let store: Arc<dyn TaskStore> = decorated.clone();
    let limits = TaskLimits {
        approval_ttl: Duration::from_millis(20),
        ..TaskLimits::default()
    };
    let (gw, broker) =
        build_gateway_for_dispatch_with_store(store.clone(), APPROVE_GUARDRAILS, limits).await;
    assert!(decorated.broker_back_ref.set(broker.clone()).is_ok());
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", "http://127.0.0.1:1");
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;
    assert!(decorated.target_task_id.set(task_id.clone()).is_ok());

    tokio::time::sleep(Duration::from_millis(60)).await;

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
    handle.stop();

    assert_eq!(
        after.state,
        TaskState::Completed,
        "the concurrent resolution must win, not be reverted by the expiry sweep: {after:?}"
    );
    assert!(
        !decorated
            .park_attempted_while_terminal
            .load(Ordering::SeqCst),
        "a late-frame None must never trigger a re-park attempt on an already-terminal task"
    );
    assert!(
        store.take_parked(&task_id).await.unwrap().is_none(),
        "nothing must ever be (re-)parked for a task that resolved to a terminal state"
    );
}

/// A `TaskStore` decorator for Important 1 (fix round 2): `transition` fails
/// exactly once for a chosen task (then recovers, like `FailTransitionStore`
/// but transient rather than permanent), reproducing the exact condition
/// `dispatch_approved`'s `apply_and_record(Frame(Working))` call can hit
/// after winning the lease. `claim_lease` is a faithful passthrough —
/// Task 17's `LeaseGuard` is what now actually releases the lease (via its
/// `Drop`) once `dispatch_approved` returns after the injected failure, so
/// this double no longer needs to simulate a release itself the way it did
/// before Task 17 existed.
struct TransitionFailsOnceThenRecoversStore {
    inner: Arc<dyn TaskStore>,
    target_task_id: OnceLock<String>,
    fired: AtomicBool,
}

#[async_trait::async_trait]
impl TaskStore for TransitionFailsOnceThenRecoversStore {
    async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
        self.inner.create(record).await
    }
    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
        self.inner.get(task_id).await
    }
    async fn transition(
        &self,
        task_id: &str,
        to: TaskState,
        reason: Option<&str>,
    ) -> Result<TaskRecord, TaskStoreError> {
        let is_target = self.target_task_id.get().is_some_and(|id| id == task_id);
        match is_target && !self.fired.swap(true, Ordering::SeqCst) {
            true => Err(TaskStoreError::Backend(
                "injected one-shot transition failure".into(),
            )),
            false => self.inner.transition(task_id, to, reason).await,
        }
    }
    async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
        self.inner.mark_degraded(task_id).await
    }
    async fn append_event(
        &self,
        task_id: &str,
        event: &NewTaskEvent,
    ) -> Result<u64, TaskStoreError> {
        self.inner.append_event(task_id, event).await
    }
    async fn read_events(
        &self,
        task_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<TaskEvent>, TaskStoreError> {
        self.inner.read_events(task_id, after_seq, limit).await
    }
    async fn claim_lease(
        &self,
        task_id: &str,
        owner: &str,
        expected: Option<&str>,
        ttl: Duration,
    ) -> Result<LeaseClaim, TaskStoreError> {
        self.inner.claim_lease(task_id, owner, expected, ttl).await
    }
    async fn heartbeat(
        &self,
        task_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<(), TaskStoreError> {
        self.inner.heartbeat(task_id, owner, ttl).await
    }
    async fn release_lease(&self, task_id: &str, owner: &str) -> Result<bool, TaskStoreError> {
        self.inner.release_lease(task_id, owner).await
    }
    async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
        self.inner.expired_leases(limit).await
    }
    async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
        self.inner.park(task_id, request).await
    }
    async fn take_parked(&self, task_id: &str) -> Result<Option<ParkedRequest>, TaskStoreError> {
        self.inner.take_parked(task_id).await
    }
    async fn list(&self, filter: &TaskListFilter) -> Result<Vec<TaskListRow>, TaskStoreError> {
        self.inner.list(filter).await
    }
    async fn set_push_config(&self, task_id: &str, cfg: &PushConfig) -> Result<(), TaskStoreError> {
        self.inner.set_push_config(task_id, cfg).await
    }
    async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
        self.inner.push_configs(task_id).await
    }
    async fn delete_push_config(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<bool, TaskStoreError> {
        self.inner.delete_push_config(task_id, config_id).await
    }
    async fn add_usage(
        &self,
        task_id: &str,
        input: u64,
        output: u64,
        cost_usd: f64,
    ) -> Result<(), TaskStoreError> {
        self.inner.add_usage(task_id, input, output, cost_usd).await
    }
    async fn set_upstream_task_id(
        &self,
        task_id: &str,
        upstream_task_id: &str,
    ) -> Result<(), TaskStoreError> {
        self.inner
            .set_upstream_task_id(task_id, upstream_task_id)
            .await
    }
    fn supports_broker_mode(&self) -> bool {
        self.inner.supports_broker_mode()
    }
    fn backend_name(&self) -> &'static str {
        "transition-fails-once-test-double"
    }
}

/// Important 1 (fix round 2): `dispatch_approved` used to append the
/// `task_dispatched` marker *before* confirming the `InputRequired ->
/// Working` transition had actually committed — so a store error on that
/// transition (exactly what `TransitionFailsOnceThenRecoversStore` injects)
/// left the marker durably written anyway. From that moment,
/// `pending_approval`'s seq filter (`task_dispatched` seq now exceeding
/// `task_approved` seq) made the approval permanently unrecoverable: it
/// would never dispatch, never expire (`parked == None`), and never reach
/// a terminal state — not even once the transient store failure clears, and
/// not even once Task 17's lease-reclaim mechanism lets the task be
/// re-claimed, because the marker itself — not only the lease — was what
/// blocked it.
///
/// Since Task 17, the failed attempt's `LeaseGuard` releases the lease via
/// its own `Drop` the instant `dispatch_approved` returns (no test-side
/// simulation needed any more, unlike the round this test was written in):
/// the very next sweep tick's `claim_lease(expected: None)` wins the lease
/// again and retries, with nothing holding it back but the marker-ordering
/// bug this test actually targets.
///
/// RED evidence: reverting the fix (restoring the marker-append block to
/// its round 1 position, before `apply_and_record`) makes this test hang
/// at `wait_for_requests`/`wait_for_task_state` — the task never reaches
/// `Working` and upstream is never called, because the marker burned on the
/// failing attempt permanently blocks `pending_approval` even once the
/// lease itself is reclaimed.
#[tokio::test]
async fn failed_transition_does_not_burn_the_dispatched_marker_so_recovery_still_dispatches() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let sqlite_store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let decorated: Arc<TransitionFailsOnceThenRecoversStore> =
        Arc::new(TransitionFailsOnceThenRecoversStore {
            inner: sqlite_store.clone(),
            target_task_id: OnceLock::new(),
            fired: AtomicBool::new(false),
        });
    let store: Arc<dyn TaskStore> = decorated.clone();
    let (gw, broker) = build_gateway_for_dispatch_with_store(
        store.clone(),
        APPROVE_GUARDRAILS,
        TaskLimits::default(),
    )
    .await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    // A genuine approval, via the real `approve` route.
    let task_id = park_task(app.clone(), "worker", "tenant-a").await;
    assert!(decorated.target_task_id.set(task_id.clone()).is_ok());
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    // Wait for the injected transition failure to actually fire once.
    // Unlike before Task 17, this test cannot then pause to inspect an
    // "only just failed, not yet recovered" snapshot: the failed attempt's
    // `LeaseGuard` releases the lease via `Drop` as soon as
    // `dispatch_approved` returns, and the worker's own sweep loop (still
    // running, every 10ms) reclaims and retries with no test-side
    // simulation needed — fast enough that any fixed sleep here would race
    // the recovery it's trying to observe before it happens.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !decorated.fired.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the injected transition failure never fired");

    let after = wait_for_task_state(&store, &task_id, |s| s == TaskState::Working).await;
    assert_eq!(after.state, TaskState::Working, "{after:?}");
    wait_for_requests(&upstream, 1).await;

    // The actual Important 1 invariant, checked once the task has settled:
    // the failed attempt must not have left a stray `task_dispatched`
    // marker of its own — recovery must have gone through exactly one
    // successful transition and exactly one marker, not two.
    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    let dispatched_markers = events
        .iter()
        .filter(|e| e.event_type == "task_dispatched")
        .count();
    assert_eq!(
        dispatched_markers, 1,
        "a failed transition must not burn its own task_dispatched marker, leaving more than \
         one once recovery succeeds: {events:?}"
    );
}

/// Closes Task 16's open Critical, carried into Task 17 for exactly this
/// reason: reproduces the carry file's five-step path end to end through
/// the real HTTP surface (not a fabricated event log) and proves it
/// dispatches rather than being lost forever to the first turn's own,
/// never-released lease.
///
/// 1. Park (the agent's own `requiresApproval`, no guardrail policy
///    needed), approve, and let the real `DispatchWorker` claim the lease
///    and dispatch — exactly like `approved_task_is_dispatched_with_no_
///    live_request`.
/// 2. The mocked upstream answers this first call with `input-required`
///    (a follow-up question, not a park): `Frame(InputRequired)` applies,
///    `parked` stays `None`, and — before Task 17 — the lease stays held
///    by this first dispatch forever, because nothing released it.
/// 3. The client answers on the *same* task (`params.message.taskId`);
///    `resolve_existing_task_context` finds it, and `requiresApproval`
///    parks it again.
/// 4. A second, genuine approval lands — a new `task_approved` event whose
///    seq exceeds the first dispatch's `task_dispatched` marker.
/// 5. The dispatch worker's sweep must claim the lease again and perform
///    this second dispatch — the mocked upstream's second reply
///    (`working`) is what proves it actually happened, not merely that
///    the admission filter let it through.
///
/// RED evidence: reverting `tasks::dispatch::dispatch_approved` to a bare
/// `claim_lease` with nothing ever releasing it (this module's shape
/// before Task 17) makes this test hang at the second `wait_for_task_
/// state`: every sweep after step 4 sees `Conflict` against the first
/// dispatch's own still-live owner and returns, forever — upstream never
/// receives a second request.
#[tokio::test]
async fn second_approved_turn_dispatches_because_the_first_turns_lease_was_released() {
    let upstream = MockServer::start().await;
    let call_count = Arc::new(AtomicUsize::new(0));
    {
        let call_count = call_count.clone();
        Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/a2a"))
            .and(MethodIs("message/send"))
            .respond_with(move |_req: &WireRequest| {
                let state = match call_count.fetch_add(1, Ordering::SeqCst) {
                    0 => "input-required",
                    _ => "working",
                };
                ResponseTemplate::new(200).set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": { "id": "upstream-1", "status": { "state": state } }
                }))
            })
            .mount(&upstream)
            .await;
    }

    let (gw, store, broker) = build_gateway_for_dispatch(
        "[guardrails.default]\nscanners = []\n",
        TaskLimits::default(),
        None,
    )
    .await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent_requiring_approval(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    // Step 1: park (agent_requires_approval) and approve turn 1.
    let task_id = park_task(app.clone(), "worker", "tenant-a").await;
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    // Step 2: the worker dispatches turn 1; upstream's `input-required`
    // reply sends the task back to `InputRequired` with no park of its
    // own, and (pre-Task-17) a lease nothing will ever release.
    //
    // Two waits, not one (fix round 1, Minor 3 — the brief's own suggested
    // replacement, a bare `wait_for_task_state(.. == InputRequired)` in
    // place of this, turned out to be vacuous and wrong: the task is
    // already `InputRequired` from the initial park in step 1, before
    // turn 1's dispatch has even been swept, so that predicate is already
    // satisfied at t=0 and the wait returns immediately. Dropping
    // `wait_for_requests` entirely then lets step 3 race *ahead* of the
    // sweep that is supposed to claim turn 1's lease: step 3's own
    // `requiresApproval` re-park can land first and make the row look
    // still-parked to the very next sweep, which then routes it to
    // `maybe_expire` instead of `dispatch_approved` and turn 1 is never
    // dispatched at all — this reliably timed out at step 5 when tried).
    //
    // `wait_for_requests(&upstream, 1)` first proves turn 1's own
    // dispatch has already claimed the lease and moved the task to
    // `Working` — `dispatch_approved` applies that transition strictly
    // before its upstream HTTP call, so receipt of that call is proof the
    // transition already landed — which closes the race above. Only
    // *then* does waiting for `InputRequired` mean anything: starting
    // from `Working`, it is no longer vacuous, and it closes the
    // original Minor 3 concern — `Frame(InputRequired)` is applied only
    // after that same response *returns*, strictly after upstream
    // receives it, so step 3 must not fire until this second wait, not
    // the first, is satisfied.
    wait_for_requests(&upstream, 1).await;
    wait_for_task_state(&store, &task_id, |s| s == TaskState::InputRequired).await;

    // Step 3: the client answers on the same task; `requiresApproval`
    // parks it again.
    let (status, body) = post_a2a_as(
        app.clone(),
        "worker",
        "tenant-a",
        json!({
            "jsonrpc": "2.0",
            "id": "req-turn-2",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "parts": [{ "kind": "text", "text": "here is my answer" }],
                    "taskId": task_id,
                }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(
        body["result"]["status"]["state"], "input-required",
        "{body:?}"
    );

    // Step 4: a second, genuine approval.
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    // Step 5: the sweep must dispatch the second approval rather than
    // losing forever to the first turn's still-unreleased lease.
    let after = wait_for_task_state(&store, &task_id, |s| s == TaskState::Working).await;
    assert_eq!(after.state, TaskState::Working, "{after:?}");
    wait_for_requests(&upstream, 2).await;
}

/// A `TaskStore` decorator that deterministically reproduces the exact race
/// Important 5 describes — "another task absorbs a late frame between the
/// two reads" inside `tasks/dispatch.rs::apply_and_record` — rather than
/// relying on real thread timing. Just before delegating `target_task_id`'s
/// own `transition` call (task A, about to be moved to `Working` by the
/// dispatch worker under test) to `inner`, it drives a second, unrelated,
/// already-terminal task (task B, `decoy_task_id`) through `broker_back_
/// ref`'s own `TaskBroker::apply` — which bumps the *same* broker's shared
/// `late_frame_count()` the old, buggy `apply_and_record` diffed.
/// `broker_back_ref` is filled in once the broker exists (it is built from
/// this very store), and `target_task_id`/`decoy_task_id` are filled in
/// once those tasks are minted — all three via `OnceLock`, set once, read
/// many times, mirroring `task_broker.rs`'s own `RaceInjectingStore`
/// pattern for a deterministic, non-flaky race.
struct DecoyLateFrameOnTransition {
    inner: Arc<dyn TaskStore>,
    target_task_id: OnceLock<String>,
    decoy_task_id: OnceLock<String>,
    broker_back_ref: OnceLock<Arc<TaskBroker>>,
    fired: AtomicBool,
}

#[async_trait::async_trait]
impl TaskStore for DecoyLateFrameOnTransition {
    async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
        self.inner.create(record).await
    }
    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
        self.inner.get(task_id).await
    }
    async fn transition(
        &self,
        task_id: &str,
        to: TaskState,
        reason: Option<&str>,
    ) -> Result<TaskRecord, TaskStoreError> {
        let is_target = self.target_task_id.get().is_some_and(|id| id == task_id);
        if is_target && !self.fired.swap(true, Ordering::SeqCst) {
            if let (Some(broker), Some(decoy)) =
                (self.broker_back_ref.get(), self.decoy_task_id.get())
            {
                let _ = broker
                    .apply(decoy, UpstreamEvent::Frame(TaskState::Working))
                    .await;
            }
        }
        self.inner.transition(task_id, to, reason).await
    }
    async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
        self.inner.mark_degraded(task_id).await
    }
    async fn append_event(
        &self,
        task_id: &str,
        event: &NewTaskEvent,
    ) -> Result<u64, TaskStoreError> {
        self.inner.append_event(task_id, event).await
    }
    async fn read_events(
        &self,
        task_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<TaskEvent>, TaskStoreError> {
        self.inner.read_events(task_id, after_seq, limit).await
    }
    async fn claim_lease(
        &self,
        task_id: &str,
        owner: &str,
        expected: Option<&str>,
        ttl: Duration,
    ) -> Result<LeaseClaim, TaskStoreError> {
        self.inner.claim_lease(task_id, owner, expected, ttl).await
    }
    async fn heartbeat(
        &self,
        task_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<(), TaskStoreError> {
        self.inner.heartbeat(task_id, owner, ttl).await
    }
    async fn release_lease(&self, task_id: &str, owner: &str) -> Result<bool, TaskStoreError> {
        self.inner.release_lease(task_id, owner).await
    }
    async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
        self.inner.expired_leases(limit).await
    }
    async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
        self.inner.park(task_id, request).await
    }
    async fn take_parked(&self, task_id: &str) -> Result<Option<ParkedRequest>, TaskStoreError> {
        self.inner.take_parked(task_id).await
    }
    async fn list(&self, filter: &TaskListFilter) -> Result<Vec<TaskListRow>, TaskStoreError> {
        self.inner.list(filter).await
    }
    async fn set_push_config(&self, task_id: &str, cfg: &PushConfig) -> Result<(), TaskStoreError> {
        self.inner.set_push_config(task_id, cfg).await
    }
    async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
        self.inner.push_configs(task_id).await
    }
    async fn delete_push_config(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<bool, TaskStoreError> {
        self.inner.delete_push_config(task_id, config_id).await
    }
    async fn add_usage(
        &self,
        task_id: &str,
        input: u64,
        output: u64,
        cost_usd: f64,
    ) -> Result<(), TaskStoreError> {
        self.inner.add_usage(task_id, input, output, cost_usd).await
    }
    async fn set_upstream_task_id(
        &self,
        task_id: &str,
        upstream_task_id: &str,
    ) -> Result<(), TaskStoreError> {
        self.inner
            .set_upstream_task_id(task_id, upstream_task_id)
            .await
    }
    fn supports_broker_mode(&self) -> bool {
        self.inner.supports_broker_mode()
    }
    fn backend_name(&self) -> &'static str {
        "decoy-late-frame-test-double"
    }
}

/// Important 5: `apply_and_record` decided "was this a late frame?" from a
/// diff of `TaskBroker::late_frame_count()` — one counter shared by every
/// task the broker handles. Reproduces the exact race the finding names,
/// deterministically (`DecoyLateFrameOnTransition` above): an unrelated
/// task (B) absorbs a late frame in the precise window between the
/// dispatch worker's own `Working` transition for the real task (A) being
/// decided and committed. Before the fix, this made `apply_and_record`
/// wrongly report `None` for task A's own transition — which, per the
/// store, fully succeeded — so `dispatch_approved` returned early and
/// never called `perform_dispatch`: task A is silently abandoned at
/// `Working` with no upstream call ever made, and no sweep ever revisits
/// it (the sweep only lists `InputRequired`).
#[tokio::test]
async fn concurrent_late_frame_on_another_task_does_not_abort_a_successful_dispatch() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let sqlite_store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let decorated: Arc<DecoyLateFrameOnTransition> = Arc::new(DecoyLateFrameOnTransition {
        inner: sqlite_store.clone(),
        target_task_id: OnceLock::new(),
        decoy_task_id: OnceLock::new(),
        broker_back_ref: OnceLock::new(),
        fired: AtomicBool::new(false),
    });
    let store: Arc<dyn TaskStore> = decorated.clone();
    let (gw, broker) = build_gateway_for_dispatch_with_store(
        store.clone(),
        APPROVE_GUARDRAILS,
        TaskLimits::default(),
    )
    .await;
    assert!(decorated.broker_back_ref.set(broker.clone()).is_ok());

    // Task B: an unrelated, already-terminal decoy.
    let decoy = broker
        .create(NewTask {
            agent_id: "decoy-agent".to_string(),
            tenant: "tenant-a".to_string(),
            workspace: None,
            user: None,
            context_id: None,
        })
        .await
        .unwrap();
    broker
        .apply(&decoy.task_id, UpstreamEvent::Frame(TaskState::Completed))
        .await
        .unwrap();
    assert!(decorated.decoy_task_id.set(decoy.task_id.clone()).is_ok());

    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    // Task A: the real, genuinely approved task under test.
    let task_id = park_task(app.clone(), "worker", "tenant-a").await;
    assert!(decorated.target_task_id.set(task_id.clone()).is_ok());
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    // The decoy's injected late frame must not silently abort task A's
    // dispatch: it must still actually reach upstream.
    wait_for_requests(&upstream, 1).await;
    let after = wait_for_task_state(&store, &task_id, |s| s == TaskState::Working).await;
    assert_eq!(after.state, TaskState::Working, "{after:?}");
}

/// Mirrors `a2a_proxy::MAX_PARKED_BODY_BYTES` (1 MiB), which is `pub(crate)`
/// and so unreachable from this external integration-test crate (fix round
/// 2, Minor 2: re-derived here rather than widened for test-only reuse).
const MAX_PARKED_BODY_BYTES_FOR_TEST: usize = 1024 * 1024;

/// Important 6: `record_dispatch_result` embedded the whole parsed upstream
/// body in `details`, with no response-size limit on the HTTP client that
/// receives it. Mounts a reply over `MAX_PARKED_BODY_BYTES` (1 MiB) and
/// asserts the recorded `dispatch_result` event itself stays bounded,
/// never embedding the oversized body whole.
///
/// Fix round 2, Minor 2: the original assertion (`encoded_len < 2 * 1024 *
/// 1024` against this same 2 MiB reply) didn't pin the cap at all — fix
/// round 1's own report measured the *uncapped* recording of this exact
/// reply at 2097268 bytes, under the 2 MiB bound by sheer JSON overhead
/// alone, so that assertion would have passed with a cap anywhere below
/// ~2 MiB, including effectively no cap. Asserts against the real constant
/// plus a small encoding-overhead margin instead, and pins the truncation
/// shape (`truncated`, `original_len`) rather than only a byte count.
#[tokio::test]
async fn oversized_upstream_reply_is_capped_in_the_dispatch_result_event() {
    let upstream = MockServer::start().await;
    let huge = "x".repeat(2 * 1024 * 1024);
    let response_body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": { "id": "upstream-1", "status": { "state": "completed" }, "junk": huge }
    });
    // The exact wire length of the reply above — not a guessed "2 MiB", since
    // the surrounding JSON-RPC envelope adds a few dozen bytes on top of the
    // 2 MiB `junk` string itself.
    let expected_original_len = serde_json::to_vec(&response_body).unwrap().len();
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(response_body))
        .mount(&upstream)
        .await;

    let (gw, store, broker) =
        build_gateway_for_dispatch(APPROVE_GUARDRAILS, TaskLimits::default(), None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;

    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    let dispatch_result = events
        .iter()
        .find(|e| e.event_type == "dispatch_result")
        .expect("dispatch must still record a dispatch_result event for an oversized reply");
    let encoded_len = serde_json::to_vec(&dispatch_result.details).unwrap().len();
    // The cap is enforced on the *raw* prefix (`MAX_PARKED_BODY_BYTES`), but
    // that prefix is then base64-encoded into `body_prefix_base64` — a ~4/3
    // expansion — before being embedded in `details`, so the bound here
    // must account for that encoding, not just a flat JSON-overhead margin.
    let max_encoded_prefix_len = base64::engine::general_purpose::STANDARD
        .encode(vec![0u8; MAX_PARKED_BODY_BYTES_FOR_TEST])
        .len();
    assert!(
        encoded_len <= max_encoded_prefix_len + 4096,
        "an oversized upstream reply must be capped at MAX_PARKED_BODY_BYTES (base64-encoded) \
         plus a small JSON-overhead margin, not merely under the 2 MiB reply size: \
         {encoded_len} bytes"
    );
    assert_eq!(
        dispatch_result.details["truncated"], true,
        "{:?}",
        dispatch_result.details
    );
    assert_eq!(
        dispatch_result.details["original_len"], expected_original_len,
        "{:?}",
        dispatch_result.details
    );
}

/// Fix round 2, Minor 5 (Ruling F): round 1's Minor 9 added a fallback from
/// `resume.ctx.agent_id` to `record.agent_id` in `build_request_ctx`, "for
/// consistency with `workspace`/`user` immediately above it". That finding
/// was wrong and the fallback has been reverted — `record.agent_id` is the
/// registered **target** A2A agent, not the same namespace as
/// `resume.ctx.agent_id` (the caller's own `x-synapse-agent-id`), unlike
/// `workspace`/`user`, which genuinely are the same namespace as their
/// `record` counterparts.
///
/// This test used to assert the fallback's own effect (the dispatch
/// succeeding by bucketing under the target agent, `"worker"`, rather than
/// under the admission's own `"_anonymous"` bucket). It now guards against
/// that fallback reappearing: admission and the post-approval re-check must
/// stay bound to the *same* quota bucket (both `"_anonymous"`, since
/// neither call in this test ever sends `x-synapse-agent-id`), so the
/// re-check correctly collides with the bucket the admission itself already
/// exhausted and is denied — exactly the quota-pairing guarantee
/// `quota_denial_after_approval_rejects_without_bypassing` proves for
/// `scope_by = "tenant"`, here proven for `scope_by = "agent"` specifically
/// because that is the scope the reverted fallback would have broken.
#[tokio::test]
async fn agent_id_has_no_fallback_so_admission_and_recheck_share_one_quota_bucket() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let quota_policy = QuotaPolicy::from_toml_str(
        r#"
        [[quotas]]
        name = "agent-scoped"
        scope_by = "agent"
        surfaces = ["a2a"]
        tenants = ["tenant-a"]
        a2a_agents = ["worker"]
        requests_per_minute = 1
        burst_requests = 1
        "#,
    )
    .unwrap();

    let (gw, store, broker) = build_gateway_for_dispatch(
        APPROVE_GUARDRAILS,
        TaskLimits::default(),
        Some(quota_policy),
    )
    .await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    // This call's own admission consumes the single allowed request for
    // the "_anonymous" agent-scoped bucket (no `x-synapse-agent-id` header
    // is ever sent in this test).
    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
    assert_eq!(
        after.state,
        TaskState::Rejected,
        "with no fallback, the re-check stays scoped to the caller's own namespace \
         (\"_anonymous\" here) and must share — not escape — the bucket the original \
         admission already exhausted: {after:?}"
    );
    assert_eq!(
        after.failure_reason.as_deref(),
        Some("quota_after_approval"),
        "{after:?}"
    );
    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a correctly paired quota denial must never reach upstream"
    );
}
