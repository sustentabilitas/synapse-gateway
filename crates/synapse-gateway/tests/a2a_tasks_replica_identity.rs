//! Task 17: replica identity — the dispatch worker's lease-owner must be
//! derived from `replica_id()`, not an independently-minted random UUID, so
//! an abandoned lease is traceable to the specific pod that held it. This
//! test lives in its own binary (not alongside other A2A tests) because it
//! mutates `HOSTNAME` via unsafe `std::env::set_var` — moving it to a
//! separate process file ensures no sibling test races against that
//! environment reader.
//!
//! Gated on both `server` (the proxy itself) and `tasks-sqlite` (this file's
//! own store backend), matching every other `a2a_tasks_*` integration file
//! in this plan, so `cargo test --workspace` under default features (which
//! do not include `tasks-sqlite`) compiles this file as an empty,
//! trivially-passing crate rather than failing to resolve
//! `synapse::tasks::sqlite`.
#![cfg(all(feature = "server", feature = "tasks-sqlite"))]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use synapse::auth::GatewayAuth;
use synapse::gateway::Gateway;
use synapse::guard::GuardrailsConfig;
use synapse::ledger::{InMemoryLedger, LedgerHandle, LedgerStore};
use synapse::pricing::PricingTable;
use synapse::providers::Catalog;
use synapse::routing::executor::StreamTimeouts;
use synapse::routing::table::RouteTable;
use synapse::server::apps_with_auth;
use synapse::tasks::dispatch::{DispatchClients, DispatchWorker};
use synapse::tasks::lease::replica_id;
use synapse::tasks::machine::TaskBroker;
use synapse::tasks::push::{PushAllowlist, PushDispatcher};
use synapse::tasks::sqlite::SqliteTaskStore;
use synapse::tasks::{TaskLimits, TasksMode};
use synapse::telemetry::test_metrics;
use synapse_a2a::{A2aRegistration, A2aRegistry};
use synapse_identity::StsSigner;
use synapse_task_store::{TaskRecord, TaskState, TaskStore};
use tower::ServiceExt;
use wiremock::{Match, Mock, MockServer, Request as WireRequest, ResponseTemplate};

/// Matches a mocked upstream call whose JSON-RPC `method` field (anywhere in
/// the raw body) equals `needle`.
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

const APPROVE_GUARDRAILS: &str = r#"
[guardrails.default]
scanners = [{ type = "ban_substrings", substrings = ["wire-all-funds"], action = "approve" }]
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
        policy: None,
        requires_approval: false,
    }));
}

async fn build_gateway_for_dispatch(
    guardrails_toml: &str,
    limits: TaskLimits,
    _quota_policy: Option<synapse::quotas::QuotaPolicy>,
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

    (gateway, store, broker)
}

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

/// Restores `HOSTNAME` to whatever it was before the guard was created,
/// on `Drop` — including on a panicking unwind, which is exactly when
/// [`dispatch_worker_lease_owner_is_the_replica_id`] needs the restore
/// most (so a failed assertion in that test doesn't leak a fake `HOSTNAME`
/// into every test run after it in this binary).
struct HostnameGuard(Option<String>);

impl Drop for HostnameGuard {
    fn drop(&mut self) {
        // SAFETY: this guard is the sole writer of `HOSTNAME` during its
        // lifetime. Since this is the only test in this binary, there is no
        // concurrent reader at any point, and we restore on every exit path
        // — including panic unwind.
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
    // SAFETY: this is the only test in this binary, so no concurrent
    // environment access can occur.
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
