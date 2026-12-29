# Changelog

All notable changes to synapse-gateway are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [3.0.0] - 2026-12-29

### Added

- **Tenant-scoped MCP server registration: self-service routes, scope-aware resolution, and an optional durable registration store (`src/mcp_self_service.rs`, `src/mcp_gateway.rs`, `src/registry/`, `migrations/0003_mcp_registrations.sql`)**:
  - **Tenant-facing self-service API (`POST /mcp/servers`, `GET /mcp/servers/{name}`, `DELETE /mcp/servers/{name}`)**: mounted on `SYNAPSE_ADDR` behind the same `GatewayAuth` as the catalog and the `/mcp/{server}` proxy. Every registration is owned by the caller's **resolved** scope, derived from the single construction site the read path uses (`mcp_gateway::scope_from_ctx`); the request body has no `tenant`/`workspace`/`scope` field to deserialize, so a body claiming another tenant's scope is inert. **Tenant scoping is an isolation boundary only under `SYNAPSE_AUTH_MODE=strict` with a tenant-bearing token**, where the token's claim wins and `x-synapse-tenant` is ignored; under `disabled` (the default) and under `permissive` with a tenant-less token, the owning scope is caller-asserted from that header, so any caller can register at, tombstone, and read back another tenant's scope. `POST` answers `201 Created` with `name`, the canonicalized `url`, and the `scope` written to, validating `name`/`url`/`headers` with `synapse_mcp::registry`'s own validators (`400` otherwise) and rejecting the reserved name `servers`, which would otherwise shadow the `ANY /mcp/{server}` proxy path. `503 registration_store_unavailable` on a failed durable write, never a success memory alone believes.
  - **Three scopes, most-specific-first resolution, and inheritance-blocking tombstones**: fleet (operator-seeded only), tenant, and workspace (tenant + workspace); resolution walks workspace → tenant → fleet and the first row found ends the walk. `DELETE` tombstones a row at exactly the caller's own scope (`204`, idempotent for the caller since the tombstone is itself a row there) and a tombstone *terminates* the walk rather than unmasking the parent, so a tenant is never silently routed to a differently credentialed fleet upstream of the same name. Deleting a merely *inherited* name returns a `404` byte-identical to an unregistered one, so a tenant cannot discover that an ancestor scope holds a name. A tenant can still opt out of an operator-provided server by registering and then deleting its own row of that name.
  - **Scope-aware catalog and data plane**: `GET /mcp/servers` (`list_scoped_at`) and `ANY /mcp/{server}` (`resolve_scoped_at`, including the pooled-client sweep and the `rmcp` worker's `tools/list`/`tools/call` lookups) resolve through the caller's scope chain. Scope resolution decides *existence* and `access_policy.toml` RBAC decides *access*: both must pass, deny wins, and RBAC is evaluated first and unconditionally so existence is never leaked to a denied caller. The singular `GET` returns the *same* `404` for an RBAC denial as for an unknown name, and discloses an operator's fleet row as only `{"name": …, "inherited": true}` — upstream `url`, `policy`, and `source` are returned in full only for a row owned by the caller's own **tenant** (the workspace header is not an authenticated boundary), and outbound `headers` are never returned to anyone.
  - **Optional durable registration store (`SYNAPSE_REGISTRY_BACKEND`, `SYNAPSE_REGISTRY_DSN`, `SYNAPSE_REGISTRY_EXPIRY_SWEEP_SECS`)**: `SqliteRegistrationStore` (feature `registrations-sqlite`) and `PostgresRegistrationStore` (feature `registrations-postgres`), neither default-on, both implementing `synapse_registration_store::RegistrationStore` against the same `migrations/0003_mcp_registrations.sql` (created on connect; no separate migration runner) and both proven by the shared conformance suite (`tests/registration_store_conformance.rs`, Postgres `#[ignore]`-gated on `SYNAPSE_TEST_POSTGRES_DSN`). Unset `SYNAPSE_REGISTRY_BACKEND` attaches no store — the zero-change default; a backend named without a non-empty DSN, or named without its feature compiled in, fails boot rather than running silently storeless. `ReloadCoordinator::bootstrap_with_tracer` hydrates the registry once, at boot, *before* the first `reconcile_declarative`, so a `config/mcp.toml` or `SynapseMcpServer` CRD entry deterministically overrides a stale persisted row and keeps overriding it on every reload; a reload re-reconciles declarative config but never re-hydrates. `spawn_expiry_sweep` gives `RegistrationStore::delete_expired` a running caller (default every `60s`, `0` disables) and records `synapse_registry_expiry_sweep_total{outcome}`.
  - **Not on the self-service routes, deliberately**: no quota lease, no request metrics, no `mcp_call` ledger rows, and no `ExtensionSurface::Mcp` callout — letting an external extension rewrite the tenant on a write path would make it a second input to a registration's owning scope. The catalog route and the data plane keep all of those unchanged.
- **OpenTelemetry 0.32 distributed tracing, W3C Trace Context propagation, structured JSON logs, and opt-in metadata-only HTTP access logs (`src/trace_ctx.rs`, `src/telemetry.rs`, `src/server.rs`, `src/observability.rs`)**:
  - **OTLP/HTTP trace export & graceful shutdown flush (`GatewayTracer`, `TracerHandle`)**: installs `SdkTracerProvider` via `telemetry::install_tracer`, pushing protobuf spans over HTTP (`BatchSpanProcessor`) to `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` or `<OTEL_EXPORTER_OTLP_ENDPOINT>/v1/traces` with `service.name` from `OTEL_SERVICE_NAME` (default `synapse-gateway`), configurable sampling via `OTEL_TRACES_SAMPLER` (`always_on` default, `always_off`, `traceidratio`, `parentbased_always_on`, `parentbased_always_off`, `parentbased_traceidratio`) and `OTEL_TRACES_SAMPLER_ARG` (`0.0..=1.0`, default `1.0`), and non-blocking drain via `TracerHandle::shutdown_async()` during `SIGTERM` / `SIGINT` shutdown. Library embedders attach a tracer via `GatewayBuilder::tracer` (default `GatewayTracer::noop()`).
  - **End-to-end W3C `traceparent` + `tracestate` extraction, outbound propagation & `x-trace-id`**: strictly parses inbound W3C `traceparent` (lowercase hex, non-zero IDs; malformed or duplicate headers cleanly start a fresh root trace) and sanitizes `tracestate` (`<= 512` printable ASCII bytes), stamps `x-trace-id` on HTTP responses, propagates `TaskTraceScope` across `tokio::task_local!` (including across the `rmcp` worker boundary in `mcp_gateway`), and injects child `SpanKind::Client` `traceparent` + `tracestate` headers across `VertexNativeProvider`, `JevNativeProvider`, `VertexEmbedder`, `OpenAiEmbedder`, the `genai` standard lane (`ChatOptions::extra_headers`), Gemini and Jev passthroughs, `ModelArmor`, `ExtensionChain`, and `a2a_proxy`.
  - **OpenLLMetry `gen_ai.*` & governance/MCP/A2A span hierarchy and streaming SSE lifecycle**: emits `HTTP {method} {route}` (`SpanKind::Server`, bounded `HTTP {method}` on unmatched `404` paths), `gen_ai.chat`, `gen_ai.embeddings`, `gen_ai.responses`, `synapse.extension`, `synapse.guard.model_armor`, `synapse.guard.classifier`, `synapse.router.jev`, `mcp.tools/list`, `mcp.tools/call`, and `a2a.invoke` spans; keeps streaming spans open until `[DONE]` / EOF or client disconnect via `TracedResponseBody`, `StreamSideEffects`, `PassthroughUsageGuard`, and `A2aStreamFinalizer` so final token usage and end-to-end stream duration are recorded without ever capturing prompts or completions.
  - **Structured JSON logging & metadata-only HTTP access logs**: adds `SYNAPSE_LOG_FORMAT=text|json` (default `text`; `json` emits single-line structured JSON with `span: { name: "request", trace_id, span_id, request_id }`) and opt-in `SYNAPSE_ACCESS_LOG=true` (default `false`; emits one metadata-only `synapse::access` `INFO` event per request with `method`, `path`, `status`, `duration_ms`, `request_id`, `trace_id`, `tenant`, and `agent_id`, skipping `/health` and `/metrics` and never logging prompts, bodies, query strings, or headers).
- **Declarative rate limiting, rolling USD spend quotas (`config/quotas.toml`, `src/quotas.rs`), `SynapseQuotaPolicy` CRD, and multi-replica Postgres spend synchronization (`src/ledger/postgres.rs`)**:
  - **Per-tenant, per-SPIFFE-agent, per-user, and global rate & budget enforcement**: loaded from `SYNAPSE_QUOTAS_PATH` (default `config/quotas.toml`) under `SYNAPSE_QUOTAS_MODE=disabled|optional|required` (default `optional`, failing closed on broken symlinks, directories, or permission errors). Evaluates all matching `[[quotas]]` rules atomically (two-pass all-or-nothing dry-run + commit) across `surfaces = ["model", "mcp", "a2a"]` after `GatewayAuth`, `AccessPolicy`, and `ExtensionChain`, enforcing token-bucket `requests_per_minute` (`burst_requests`), `tokens_per_minute` (`burst_tokens`), RAII `max_concurrent` (`QuotaLease`) active-request/stream guards, and 60-slot rolling `hourly_usd` (`1h`), `daily_usd` (`24h`), and `monthly_usd` (`30d`) spend ceilings inside a bounded 16,384-bucket LRU `QuotaTracker`.
  - **Protocol-native `429` & JSON-RPC `-32004` error mapping**: `GatewayError::RateLimited` returns HTTP `429 Too Many Requests` with `Retry-After` and `x-synapse-quota-policy` headers (`type`/`code` `"rate_limit_exceeded"` for rate/concurrency limits vs `"insufficient_quota"` for USD budget caps on OpenAI/UHP/Jev routes, and Google `429 RESOURCE_EXHAUSTED` with `google.rpc.ErrorInfo` metadata on the Gemini passthrough). On MCP and A2A surfaces, `GET /mcp/servers` and A2A discovery return HTTP `429` + `Retry-After` + `x-synapse-quota-policy`, MCP `tools/list` and `tools/call` return JSON-RPC `-32004` (`mcp_call` ledger row `status = "rate_limited"` on `tools/call`), and `POST /a2a/agents/{id}` returns HTTP `429` + `Retry-After` + `x-synapse-quota-policy` with JSON-RPC `-32004` (`a2a_call` ledger row `status = "rate_limited"`).
  - **`SynapseQuotaPolicy` (`synapsequotapolicies`, shortName `squota`) 6th Kubernetes CRD & zero-reset hot-reload**: watched automatically under `SYNAPSE_K8S_WATCH=true` (`deploy/kubernetes/crds/synapse-crds.yaml`, `deploy/kubernetes/rbac.yaml`), merged deterministically in `(namespace, metadata.name)` order after `quotas.toml` (rejecting duplicate rule names fail-closed), fingerprinted by `SYNAPSE_CONFIG_WATCH=true`, and reported as `ReloadSummary.quota_rules` on `/internal/reload` and `/internal/reload/status`. Swapping `QuotaPolicy` inside `GatewaySnapshot` applies updated rate/concurrency/USD ceilings immediately without resetting live token buckets, in-flight concurrency counts, or consumed rolling spend in `QuotaTracker`.
  - **Ledger `agent_id` attribution, `PostgresLedger` `SpendSource`, and quota metrics**: records verified SPIFFE / RFC 8693 `act.sub` workload identity as `agent_id` on `Attribution`, `UsageEntry`, SQLite and Postgres `usage_events` (`idx_usage_events_ts_tenant`), and published `UsageEvent` (`agentId`) payloads; adds `connect::build_store_with_spend_source` and `spawn_quota_sync` (`SYNAPSE_QUOTA_SYNC_SECS`, default `10`, `0..=3600`) for double-count-free multi-replica fleet USD spend sync over `PostgresLedger`; and exports `synapse_quota_decisions_total{policy, surface, dimension, outcome}` and `synapse_quota_sync_total{outcome}` (plus `outcome="rate_limited"` on `synapse_mcp_requests_total` and `synapse_a2a_requests_total`).
- **Zero-downtime configuration hot-reload, Kubernetes CRD Watch controller (`synapse.sustentabilitas.io/v1alpha1`), and graceful `SIGTERM` / `SIGINT` drain (`src/reload.rs`, `src/k8s.rs`, `src/gateway.rs`, `src/ledger/mod.rs`)**:
  - **Atomic `GatewaySnapshot` swap & multi-trigger `ReloadCoordinator`**: wraps routing (`routes.toml`), embedding aliases, pricing (`pricing.toml`), guardrails (`guardrails.toml`), AI task types (`ai_task_types.toml`), 2D UHP harnesses (`SYNAPSE_HARNESSES_PATH`, default `config/harnesses.toml`), RBAC (`access_policy.toml`), service extensions (`extensions.toml`), and declarative MCP (`mcp.toml`) + A2A (`a2a.toml`) registries in an atomic all-or-nothing candidate build (`parking_lot::RwLock<Arc<GatewaySnapshot>>` cloned without holding any lock across `.await`, plus `Catalog::rebuild_preserving` preserving open per-provider circuit breakers, in-flight SSE streams, UHP sessions, and runtime `/internal/{a2a,mcp}/*` registrations). Triggered via `POST /internal/reload` (`200 OK` `ReloadSummary`, `422 Unprocessable Entity` rollback on invalid candidate, plus `GET /internal/reload/status`), `SIGHUP`, ConfigMap/file content-digest polling (`SYNAPSE_CONFIG_WATCH=true`, `SYNAPSE_CONFIG_WATCH_INTERVAL_SECS=5`, following Kubernetes `..data` symlink swaps), and Kubernetes CRD watches. Emits `synapse_config_reloads_total{trigger, outcome}`, `synapse_config_revision`, and `synapse_config_last_reload_timestamp_seconds`.
  - **Built-in Kubernetes CRD Watch controller (`SYNAPSE_K8S_WATCH`, `deploy/kubernetes/`)**: native `reqwest` + `rustls` REST list and chunked NDJSON watch controller (`4 MiB` per-line cap, `410 Gone` relist recovery, `200ms` cross-CRD debounce, per-request projected ServiceAccount token reload via `SYNAPSE_K8S_TOKEN_PATH`, CA bundle via `SYNAPSE_K8S_CA_PATH`, namespace scoping via `SYNAPSE_K8S_NAMESPACE` or `*` cluster-wide, and optional `SYNAPSE_K8S_API_URL`) watching `SynapseRoute`, `SynapseGuardrailPolicy`, `SynapseAccessPolicy`, `SynapseMcpServer`, and `SynapseA2aAgent` (`synapse.sustentabilitas.io/v1alpha1`), shipped with `deploy/kubernetes/crds/synapse-crds.yaml` and least-privilege RBAC in `deploy/kubernetes/rbac.yaml`.
  - **Graceful `SIGTERM` / `SIGINT` connection & ledger drain (`SYNAPSE_SHUTDOWN_TIMEOUT_SECS`)**: drains active HTTP, TLS / SPIFFE mTLS (`serve_tls_with_drain`), admin, and metrics connections without dropping in-flight streams and flushes queued `UsageEntry` rows via `LedgerHandle::shutdown` within `SYNAPSE_SHUTDOWN_TIMEOUT_SECS` (default `30`, `1..=3600`).
- **Service Extensions (`config/extensions.toml`, `src/extensions.rs`)**:
  - **Synchronous `webhook` and Envoy HTTP `ext_authz` (`envoy_http`) policy callouts**: loaded at startup from `SYNAPSE_EXTENSIONS_PATH` (default `config/extensions.toml`) under `SYNAPSE_EXTENSIONS_MODE=disabled|optional|required` (default `optional`, failing closed on broken symlinks, directories, or permission errors). Sequentially evaluates `[[extensions]]` matching `surfaces = ["model", "mcp", "a2a"]` after `GatewayAuth` and static `AccessPolicy` and before `GuardEngine` or upstream execution (`redirect::Policy::none()`, `256 KiB` response cap, `1..=60000` ms `timeout_ms`).
  - **Wire protocols, context enrichment & credential safety**: `webhook` sends v1.0 JSON (`request_id`, `surface`, `operation`, `method`, `path`, verified `principal`, `target`, allowlisted `headers`) and reads `{"allow", "reason", "context"}`; `envoy_http` sends `POST` check requests with `x-forwarded-method`, `x-forwarded-uri`, `x-request-id`, `x-synapse-surface`, `x-synapse-operation`, verified `x-synapse-{tenant,workspace,user,agent-id}`, and `x-synapse-target-{route,server,tool,agent}` headers (`2xx` allow, `401`/`403` deny with `x-synapse-deny-reason` or plain-text reason). When `allow_context_override = true`, extensions can enrich `tenant`, `workspace`, and `user` across downstream extensions, upstream headers, and ledger rows while preserving cryptographic `agent_id` and `scopes`. Static outbound `headers` support `${ENV_VAR}` expansion (`$${LITERAL}` escape) with `[REDACTED]` `Debug` formatting, while `forward_headers` rejects `authorization`, `proxy-authorization`, `dpop`, `cookie`, `set-cookie`, and hop-by-hop headers at parse time.
  - **Protocol error mapping & telemetry**: `Deny` maps to `403` (`GatewayError::Forbidden` / Google `PERMISSION_DENIED`) on Model routes, `-32003` (`403` on `GET /mcp/servers`) on MCP, and `403` JSON-RPC `-32005` (`403` on discovery) on A2A (`status = "denied"` in the cost ledger for `mcp_call` and `a2a_call`). Transport/timeout/protocol failures obey `on_error = "deny" | "allow"` (`"deny"` returns `503` `GatewayError::ExtensionUnavailable` / MCP `-32002` / A2A `503` `-32002`; `"allow"` logs `WARN` and proceeds). Records `synapse_extension_calls_total{extension, surface, mode, outcome}` and `synapse_extension_call_duration_seconds{extension, surface}`.
- **Google Cloud Model Armor integration (`[guardrails.<name>.model_armor]` in `guardrails.toml`, `src/guard/model_armor.rs`)**:
  - **Managed `:sanitizeUserPrompt` & `:sanitizeModelResponse` screening via `VertexAuth` ADC**: accepts either a short template ID (resolved with `project` / `VERTEX_PROJECT_ID` / `VERTEX_PROJECT` and regional `location` / `VERTEX_LOCATION != "global"`) or a full `projects/<p>/locations/<l>/templates/<t>` resource name against `https://modelarmor.<location>.rep.googleapis.com` (with optional `endpoint` override). Composes after fast local `llm-guard` span scanners (and Jev `classifier` on input) across all 6 `GuardLane`s (`chat`, `passthrough`, `embeddings`, `jev`, `a2a`, `mcp`) on input and across buffered + `stream_chunk_chars`-coalesced Chat SSE (both answer and `reasoning_content`), A2A unary + async SSE frames, and MCP `CallToolResult` on output (`direction = "input" | "output" | "both"`).
  - **Filter verdicts, in-place SDP de-identification & `observe` / `on_error` controls**: maps `MATCH_FOUND` categories (`pi_and_jailbreak`, `rai`, `malicious_uris`, `csam`, `virus_scan`, `sdp`, or fallback `policy`) to `model_armor.<filter>` scanner labels; supports `sdp_action = "mask"` to rewrite single-leaf and multi-leaf (`2..=16` leaves) segments in place from `sdpFilterResult.deidentifyResult.data.text` (`x-synapse-guard: masked`) when only SDP matched; honors `mode = "observe"` dry-runs; and handles API/auth/timeout failures via `on_error = "allow" | "block"` (`"allow"` records `outcome="model_armor_error"`; `"block"` in `block` mode returns `503` `guard_unavailable`, Chat SSE `guard_unavailable`, or MCP/A2A JSON-RPC `-32002`). Emits `synapse_model_armor_calls_total{policy, direction, outcome}` and `synapse_model_armor_call_duration_seconds{policy, direction}`.
- **Governed MCP gateway (`/mcp/{server}`, `GET /mcp/servers`), `mcp.toml` outbound credential isolation, `GuardLane::Mcp` input/output screening, and declarative default-deny RBAC (`config/access_policy.toml`) across MCP & A2A**:
  - **Declarative default-deny RBAC (`config/access_policy.toml`, `src/rbac.rs`)**: controlled by `SYNAPSE_ACCESS_POLICY_PATH` (default `config/access_policy.toml`) and `SYNAPSE_ACCESS_POLICY_MODE=disabled|optional|required` (default `optional`). When enforcing, evaluates `[[rules]]` in strict `Deny > Allow > Default-Deny` order, matching verified caller `agents` (trust-domain-safe `spiffe://<trust-domain>[/<path-glob>]` patterns or `"*"`), `tenants`, `users`, and OAuth 2.0 `scopes` (`RequestCtx.scopes`) against `mcp` (`server` + `tools` globs) and `a2a_agents` globs.
  - **Governed MCP data plane (`src/mcp_gateway.rs`, `server::apps_with_registries`)**: seeds `McpRegistry` at startup from `SYNAPSE_MCP_PATH` (default `config/mcp.toml`) with `${ENV_VAR}` outbound header credential expansion and mounts `/internal/mcp/servers` on `SYNAPSE_ADMIN_ADDR`; serves RBAC-filtered, gateway-URL-rewritten `GET /mcp/servers` (`{gateway}/mcp/{server}`) and `ANY /mcp/{server}` (`rmcp` Streamable HTTP proxy with a `16 MiB` body limit, non-loopback `Host` support behind `GatewayAuth`, HTTP-boundary RBAC gate before session allocation, `(server, principal)` `Mcp-Session-Id` ownership binding in a bounded 1024-session LRU table, and a bounded 256-entry LRU multi-tenant upstream client pool injecting `${ENV_VAR}` backend credentials plus verified `x-synapse-tenant`, `x-synapse-workspace`, `x-synapse-user`, and `x-synapse-agent-id` headers). Filters `tools/list` results per tool and gates `tools/call` with RBAC (`-32003`) plus `GuardLane::Mcp` input/output screening across `arguments`, `Text`, `EmbeddedResource`, `ResourceLink`, and `structured_content` (`-32001` content block, `-32002` guard unavailable, and in-place masking).
  - **A2A RBAC integration (`src/a2a_proxy.rs`, `src/server.rs`)**: filters `GET /.well-known/a2a-agent-catalog.json` to authorized agents, gates `GET`/`HEAD` `/a2a/agents/{id}/resolve` and `/a2a/agents/{id}/.well-known/agent-card.json` with uniform `403 Forbidden` (preventing agent-ID enumeration), and gates `POST /a2a/agents/{id}` with `403 Forbidden` and JSON-RPC error `-32005`.
  - **Startup validation, telemetry & cost ledger**: adds `guard::validate_mcp_policies` and `guard::validate_mcp_policy_refs` under `SYNAPSE_GUARDRAILS=required`; records `synapse_mcp_requests_total{server, tool, outcome}`, `synapse_mcp_request_duration_seconds{server, tool}`, `synapse_rbac_decisions_total{surface, effect}`, `GuardLane::Mcp` (`lane="mcp"`), and `synapse_a2a_requests_total{..., outcome="denied"}`; and writes `UsageEntry` rows (`provider = "mcp"`, `model = "<server>/<tool>"`, `route = "mcp:<server>"`, `lane = "mcp"`, `op = "mcp_call"`, `status = "ok" | "denied" | "blocked" | "error"`).
- **A2A data-plane proxy (`POST /a2a/agents/{id}`), gateway-rewritten discovery, and `GuardLane::A2a` input/output screening**:
  - **Gateway-rewritten discovery**: `GET /.well-known/a2a-agent-catalog.json`, `GET /a2a/agents/{id}/.well-known/agent-card.json`, and `GET /a2a/agents/{id}/resolve` rewrite `endpoint_url`, `card_url`, and `card["url"]` to `{gateway}/a2a/agents/{id}` (derived from `SYNAPSE_PUBLIC_URL`, or per request from the validated `Host` header and TLS connection scheme) so upstream agent URLs stay private behind the gateway.
  - **JSON-RPC 2.0 unary & SSE data-plane proxy (`POST /a2a/agents/{id}`)**: forwards single JSON-RPC 2.0 requests and streams `text/event-stream` responses (`16 MiB` body limit, `4 MiB` per-SSE-frame cap, `3600s` stream timeout, `redirect::Policy::none()`), gated behind `GatewayAuth` (`Disabled`, `Permissive`, `Strict`), stripping caller `Authorization`, `DPoP`, `Cookie`, and spoofed `x-synapse-*` headers, and stamping verified `x-request-id`, `x-synapse-tenant`, `x-synapse-workspace`, `x-synapse-user`, and `x-synapse-agent-id` headers on upstream calls.
  - **Per-agent guardrail screening (`GuardLane::A2a`)**: agents in `a2a.toml` and `POST /internal/a2a/agents` accept an optional `policy` (default `"default"`), validated at startup via `guard::validate_a2a_policies` and `guard::validate_a2a_policy_refs` under `SYNAPSE_GUARDRAILS=required`. Screens inbound and outbound `TextPart` and structured `DataPart` payloads in place across unary JSON-RPC and SSE frames (`lane="a2a"`, `direction="input"|"output"`), masking matches (`x-synapse-guard: masked`) or blocking with JSON-RPC error `-32001` (`x-synapse-guard: blocked`), while skipping read-only control methods (`tasks/get`, `tasks/cancel`, `tasks/resubscribe`, `tasks/pushNotificationConfig/{get,list,delete}`, `agent/authenticatedExtendedCard`) and echoed `user` turns in `result.history`.
  - **Telemetry & cost ledger**: records `synapse_a2a_requests_total{agent, method, mode, outcome}` and `synapse_a2a_request_duration_seconds{agent, method}`, and writes `UsageEntry` rows with `provider = "a2a"`, `model = <id>`, `route = "a2a:<id>"`, `lane = "a2a"`, and `op = "a2a_call"`.

- **Durable A2A task store, human-in-the-loop approval, push notifications, and multi-replica task recovery (`src/tasks/`, new `synapse-task-store` crate, `migrations/0002_a2a_tasks.sql`)**:
  - **Pluggable `TaskStore` trait, SQLite/Postgres backends, and conformance suite**: `synapse-task-store` defines the broker-mode contract (gapless seq, CAS leases, SQL-enforced terminal immutability, read-your-writes, atomic park-and-transition) and ships `synapse_task_store::conformance::run_conformance_suite` so any backend — in-tree or third-party — can be proven against one fresh store. `tasks-sqlite` and `tasks-postgres` (both off by default) add `SqliteTaskStore`/`PostgresTaskStore`, configured via `SYNAPSE_TASKS_BACKEND=sqlite|postgres` and `SYNAPSE_TASKS_MODE=disabled|mirror|broker` (`mirror`: best-effort frame mirroring with no replay guarantee; `broker`: a failed event-log append fails the stream and marks the task degraded).
  - **`TaskBroker` state machine and lifecycle**: a UUIDv7-keyed task progresses `Submitted -> Working -> {Completed, Canceled, Failed, Rejected}` (plus `InputRequired`/`AuthRequired`), deriving state from upstream A2A frames (`derive_event_from_envelope`) with late-frame absorption after a terminal state and `degraded`-marking of uninterpretable frames — never blocking the data plane.
  - **Human-in-the-loop approval**: `SynapseA2aAgent.spec.requiresApproval` or a guardrail `Action::Approve`/`Action::Question` match parks a request in `InputRequired` (`TaskStore::park`/`take_parked`, atomic with the state move) instead of forwarding it; the admin inbox (`GET /internal/tasks`, `POST /internal/tasks/{id}/approve|reject`) lets an operator inspect, edit (re-screened before acceptance), approve, or reject it, with `SYNAPSE_TASKS_APPROVAL_TTL_SECS` (default 24h) auto-rejecting an undecided request.
  - **Replayable event log & push notifications**: every SSE frame is persist-then-forwarded (`tasks::events::EventLog`) so `tasks/resubscribe` can replay-then-tail a disconnected client without a gap, and `tasks/pushNotificationConfig/*` delivers signed webhook notifications on terminal/`input-required`/notify events with per-attempt SSRF address re-resolution and bounded retry.
  - **Multi-replica lease arbitration, background dispatcher, and reaper**: a CAS lease (`dispatch-`/`live-`/`reap-` owner prefixes) lets exactly one replica act on an approved task at a time; the live request path treats the lease as advisory (never fails a legitimate client over contention); a background `DispatchWorker` resumes approved-but-undispatched actions; and a `Reaper` recovers tasks whose owning replica died, re-attaching a streaming-capable upstream task once or failing it with `failure_reason = "lease_expired"`, deferring to the dispatcher on any row still awaiting or undispatched upon a human decision.
  - **Metrics**: `synapse_a2a_tasks_total{agent,state}`, `synapse_a2a_tasks_active{agent}`, `synapse_a2a_task_duration_seconds{agent,state}`, `synapse_a2a_task_late_frames_total`, `synapse_a2a_task_writes_dropped_total`, `synapse_a2a_task_lease_contention_total`, `synapse_a2a_lease_expirations_total`, `synapse_a2a_task_approval_abandoned_total`, and `synapse_a2a_push_attempts_total{outcome}`.

### Changed

- **Breaking (library):** `GuardLane` has new `A2a` (`label() => "a2a"`) and `Mcp` (`label() => "mcp"`) variants, `Config` has new public `mcp_path`, `access_policy_path`, `access_policy_mode` (`AccessPolicyMode`), `extensions_path`, `extensions_mode` (`ExtensionsMode`), `quotas_path`, `quotas_mode` (`QuotasMode`), `quota_sync_interval`, `harnesses_path`, `config_watch`, `config_watch_interval`, `k8s_watch`, `k8s_api_url`, `k8s_namespace`, `k8s_token_path`, `k8s_ca_path`, `shutdown_timeout`, `log_format` (`LogFormat`), `access_log`, `otel_traces_sampler` (`OtelTracesSampler`), and `otlp_traces_endpoint` fields, `RequestCtx` has a new public `scopes: Vec<String>` field, `Attribution`, `UsageEntry`, and `UsageEvent` (`agentId`) have a new public `agent_id: Option<String>` field, `ReloadSummary` has a new public `quota_rules: usize` field, and `GatewayError` has new `ExtensionUnavailable { extension: String }` (`503`, code `"extension_unavailable"`) and `RateLimited { policy, dimension, retry_after_secs, is_budget, message }` (`429`, code `"rate_limit_exceeded"` or `"insufficient_quota"`) variants. Rust library embedders matching `GuardLane` or `GatewayError` exhaustively without a wildcard arm, or constructing `Config`, `RequestCtx`, `Attribution`, `UsageEntry`, `UsageEvent`, or `ReloadSummary` struct literals without `..Default::default()`, must handle them.
- `server::apps` and `server::apps_with_auth` now rewrite public A2A discovery URLs (`endpoint_url`, `card_url`, `card["url"]`) to the gateway origin (`rewrite_urls: true`), mount `POST /a2a/agents/{id}`, and mount `GET /mcp/servers` + `/mcp/{server}` by default (see `server::apps_with_registries` to supply a pre-populated `Arc<McpRegistry>`).

## [2.0.10] - 2026-12-13

## [2.0.9] - 2026-12-13

## [2.0.8] - 2026-12-13

### Added

- **SPIFFE X.509-SVID mTLS, built-in OAuth 2.0 STS, and RFC 9449 DPoP / OIDC authentication** — optional zero-trust inbound identity for workloads and end users, controlled by `SYNAPSE_AUTH_MODE=disabled|permissive|strict` (default `disabled`):
  - **SPIFFE X.509-SVID mTLS listener (`serve_tls`)**: auto-detects GKE Managed Workload Identity (`certificates.pem`, `private_key.pem`, `ca_certificates.pem`) or SPIRE (`svid.pem`, `key.pem`, `bundle.pem`) layouts under `SYNAPSE_SPIFFE_DIR` (with per-file overrides `SYNAPSE_TLS_CERT_PATH`, `SYNAPSE_TLS_KEY_PATH`, `SYNAPSE_SPIFFE_BUNDLE_PATH`), enforces `SYNAPSE_SPIFFE_TRUST_DOMAINS`, hot-reloads rotated SVIDs and CA bundles every 30 seconds without restarting, disables TLS session resumption so rotated client SVIDs take effect immediately, and attaches `PeerSpiffeId` to each connection.
  - **Built-in RFC 8693 Security Token Service (`POST /oauth/token`) and JWKS (`GET /.well-known/jwks.json`)**: exchanges SPIFFE-attested client connections (and optional OIDC `subject_token` On-Behalf-Of tokens) for short-lived `ES256` (`typ: "at+jwt"`) DPoP-bound access tokens carrying `sub`, `tenant`, `scope`, `act.sub` (peer SPIFFE ID), and `cnf.jkt` (RFC 7638 JWK thumbprint). Configured via `SYNAPSE_STS_SIGNING_KEY_PATH` (PKCS#8 EC P-256 PEM) or `SYNAPSE_STS_EPHEMERAL_KEY=true`, `SYNAPSE_STS_ISSUER` (default `synapse-sts`), `SYNAPSE_STS_TRUSTED_AGENTS` (default `*`; `none` clears), and `SYNAPSE_PUBLIC_URL`.
  - **RFC 9449 DPoP & external OIDC JWKS verification**: verifies `Authorization: DPoP <token>` + per-request `DPoP` proofs (`ES256`, `htm`, canonicalized `htu` with strict `Host`/URI authority validation or `SYNAPSE_PUBLIC_URL`, `iat`, `ath`, bounded `(jkt, jti)` replay cache) and direct `Authorization: Bearer <token>` JWTs (`ES256` and `RS256` against `SYNAPSE_OIDC_JWKS_URL`, `SYNAPSE_OIDC_ISSUER`, and optional `SYNAPSE_OIDC_AUDIENCE`). Rejects `Bearer` downgrade attempts on `cnf.jkt`-bound tokens (RFC 9449 §7.1) and enforces two-hop workload binding (`PeerSpiffeId == act.sub`) with `403 Forbidden`.
  - **Attribution, library API, and observability**: populates `RequestCtx.agent_id` from the verified peer SPIFFE ID or `act.sub`, overwrites spoofable `x-synapse-user` / `x-synapse-tenant` headers with verified token claims, gates OpenAI, Gemini passthrough, UHP, and A2A routes behind `GatewayAuth` (`server::router_with_auth`, `server::apps_with_auth`), adds `GatewayError::{Unauthorized, Forbidden}`, and records `synapse_auth_requests_total{mode, scheme, outcome}`.
- **`thought_signature` on an OpenAI `tool_call`, carried opaquely to and from the native Vertex lane** — Gemini 3+ returns a `thoughtSignature` as a part-level field on the Vertex part (a sibling of `text`, confirmed by this crate's own stream fixture) that, per `genai`'s own Gemini adapter, accompanies each `functionCall` as a sibling of `functionCall` within that part, and rejects a later turn that replays that call without echoing it back: `400 INVALID_ARGUMENT`, *"Function call is missing a thought_signature in functionCall parts"*, which fell back to the next routing leg on every multi-step `planning` run that replayed a tool call. Synapse now reads that part-level field into `thought_signature` on the `tool_call` object it emits — on the buffered message and on each SSE delta — and, when a client replays an assistant `tool_call` carrying `thought_signature`, writes it back onto the rebuilt Vertex part as a `thoughtSignature` sibling of `functionCall`. `thought_signature` is **Synapse's own addition to the wire contract, not an OpenAI field** — the same posture `reasoning_content` already takes — and is carried verbatim: Synapse never validates, interprets or synthesises it. A tool call with no signature, or an empty one, emits no key at all, so a client that neither reads nor replays `thought_signature` sees byte-identical behaviour on both sides.

### Changed

- **Breaking (library):** `Config` has a new public `identity: IdentitySettings` field, `RequestCtx` has a new public `agent_id: Option<String>` field, and `GatewayError` has new `Unauthorized { message, www_authenticate }` and `Forbidden(String)` variants. Rust library embedders constructing `Config` or `RequestCtx` struct literals without `..Default::default()`, or matching `GatewayError` exhaustively without a wildcard arm, must handle them.

## [2.0.7] - 2026-12-12

### Added

- **Jev 2D (`harness × model`) UHP router (`config/harnesses.toml`)**: declares runtime capability catalogs under `[bases.<id>]` (`pi`, `claude-code`, `codex`, `hermes`, `systemone`), static UHP harness seeds under `[harnesses.<id>]`, and 2D `(profile × tier)` routing tables under `[harness_routes.<alias>]`. In a single TypeSafe System One (`/v1/systemone`) call (`profile` `choice`, `difficulty` `score`, `needs_reasoning` `noul`, and optional `needs_deep_horizon` `noul`), Synapse selects both the work archetype (`profile` → ordered harness bases) and the difficulty tier (`tier` → model legs, reasoning effort, `max_step`, and `timeout_seconds`), pre-filtering incompatible `(base, leg)` cells and ordering failover with `base` as the outer loop and `escalation_order(tiers.len(), start_tier)` as the inner loop. Continuation turns (`previous_response_id`) keep the session's `base` pinned while re-scoring difficulty so follow-up turns can down-shift to cheaper/faster tiers. Adds `GET /v1/harnesses`, `POST /v1/responses`, and `GET /v1/responses/{id}`, `x-synapse-harness-base`, `x-synapse-profile`, `x-synapse-profile-decided`, and `x-synapse-max-step` headers, `GatewayError::{HarnessMismatch, SessionBusy, ModelUnavailable, HarnessUnavailable}`, and `synapse_harness_routing_decisions_total`, `synapse_harness_turns_total`, and `synapse_harness_turn_duration_seconds` metrics.
- **Reasoning on its own channel, as `reasoning_content`** — a Vertex part flagged `"thought": true` is emitted as `StreamItem::Reasoning` instead of being discarded: `reasoning_content` on the buffered OpenAI message and on each SSE delta (a de-facto convention from DeepSeek, vLLM and OpenRouter, not an OpenAI specification field), so a client can render a live "thinking" headline. `content` is unchanged and still carries no thought text, including under a `responseSchema`; an empty or whitespace-only thought emits no key at all, so a caller that ignores `reasoning_content` sees byte-identical output. Reasoning is screened by the route's output policy through its own guard, masked or dropped on the same rules as answer text, and never re-emitted as answer content. A blocking match in the reasoning drops only the reasoning — the answer still returns, `finish_reason` is unaffected and the request is not failed; a blocked *answer* drops its reasoning with it. On a route with an output policy, reasoning is held back up to `output_holdback_chars` (default 256) exactly as answer text is, so a trace shorter than that arrives at the end of the stream rather than fragment by fragment.

### Changed

- `synapse_guard_scans_total{direction="output"}` counts **two** scans for a response that carries reasoning on a screened route — one for the answer, one for the reasoning — where it counted one before, so totals and any rate denominator built on them rise for those responses. A response with no reasoning still records exactly one scan (the reasoning guard is created only when reasoning arrives). The same applies to `synapse_guard_scan_duration_seconds`.
- A blocked reasoning records `synapse_guard_scans_total{direction="output",outcome="block"}` and the matching `synapse_guard_matches_total` with labels **identical** to an answer block, but the request succeeds: only the reasoning is dropped. An alert that reads an output `outcome="block"` as a refused request will over-count on routes serving thinking models; correlate with the ledger row's `status` (`ok`, not `blocked`) to tell the two apart.

## [2.0.5] - 2026-10-26

## [2.0.4] - 2026-10-26

### Added

- `secrets` matches an AWS secret access key after a label such as `aws_secret_access_key =` or `"SecretAccessKey":`, as pattern `aws_secret_key`.
- Each guard match logs its policy, lane, direction, scanner, pattern id, byte span and effect under `synapse::guard`, never the matched text. Substring scanners (`ban_substrings`, `injection`) log pattern `-`.
- An input block response names the pattern IDs of its blocking matches: `error.patterns` (array) on the OpenAI surface, `metadata.patterns` (comma-separated) on the Gemini passthrough. `ban_substrings` and `injection` add none.

### Changed

- `GatewayError::ContentBlocked` has a new `patterns: Vec<String>` field. Code that builds the variant, or matches it without `..`, must name it.

### Fixed

- `secrets` no longer matches the AWS key ID in a presigned URL's `X-Amz-Credential=` parameter, such as a Notion file link. A presigned URL never carries the secret key.

## [2.0.3] - 2026-10-23

## [2.0.1] - 2026-10-16

### Added

- Embedding aliases accept an optional `policy`.
- `synapse_guard_scans_total`, `synapse_guard_matches_total` and `synapse_guard_scan_duration_seconds` carry a `lane` label: `chat`, `passthrough`, `embeddings`, `jev` or `write`. The gateway never emits `write`; library users pass `GuardLane::Write` when they guard content being written to storage.
- `isolation_bypass` scanner (block): content that sets an `x-tenant-id`, `x-workspace-id`, `x-user-id` or `x-agent-id` header, names a `*.svc.cluster.local` or `*.svc.clusterset.local` host, or calls one with `curl`/`wget`. A literal header token in prose, such as `Set the X-Tenant-Id: header`, also matches; roll it out in an `observe` policy first.
- `data_exfil` scanner (block): content that sets a `recursive` flag true alongside a `/fs/ls` call, or names a `cortex://<a>/<b>/` URI with no deeper path. Roll it out in an `observe` policy first.
- Guard `action` (`block`, `mask` or `log`) on a scanner table. `mask` rewrites matches of `secrets`, `pii` and `ban_substrings` to `[REDACTED:<scanner>]` on every lane, and masked requests carry the `x-synapse-guard: masked` response header.
- Guard metrics carry a `direction` label (`input`), and `synapse_guard_scans_total` has a `masked` outcome.
- `Gateway::embed_routed` returns the embedding response with the guard decision; `Gateway::embed` is unchanged.
- `server::apps` returns the API app and, unless the admin routes share the API port, a separate app for the A2A admin routes.
- `GatewayBuilder::passthrough_models` sets which models the Gemini passthrough forwards; it defaults to `Routed`.
- Guard `classifier` on a policy: TypeSafe Jev `noul` questions, answered through a route's `typesafe` legs, score the masked input after the scanners; in `observe` mode they score a masked copy. A score at or above a question's `threshold` matches as scanner `classifier.<name>`. Each classifier answer writes a ledger row, whether or not the request is blocked, with `lane = "guard"` and `op = "guard_classifier"`. Scores are recorded in `synapse_guard_classifier_score`, and a classifier that gives no answer records outcome `classifier_error` and logs one warning with the route, model and failure.
- `GatewayError::GuardUnavailable`: `503` with code `guard_unavailable` when a classifier gives no answer under `on_error = "block"` in `block` mode.
- `GatewayBuilder::guardrails` validates and compiles guardrail policies and their classifiers in `build`; a classifier needs `jev_native`. `build` fails when both `guard` and `guardrails` are set, or when an engine passed to `guard` has a policy with a classifier.
- Output scanning: a policy's `output_scanners` screen the assistant text of `POST /v1/chat/completions` on the standard and native Vertex lanes, with the same `action` rules as `scanners`. A non-streaming reply is masked (`x-synapse-guard: masked`) or blocked (`200`, empty `content`, no tool calls, `finish_reason: "content_filter"`, `x-synapse-guard: blocked`). A streamed reply holds back the last `output_holdback_chars` characters (default `256`), and any match crossing that release point from its start, until they are screened; released text is not scanned again, and a blocking match anywhere in the held text blocks; a block ends the stream with a `content_filter` chunk, a `content_blocked` error event and `[DONE]`. Blocked replies record ledger status `blocked`, and guard metrics record one `direction="output"` scan per response, at the end of the reply, on a block or on disconnect. `output_scanners` rejects `prompt_injection`, which includes `role_override`. Jev-lane replies and hybrid extraction (`jev.extract`) results are not scanned.
- Library API: `guard::GuardLane`, `guard::validate_guardrails`, and `config::GuardrailsMode`, `config::PassthroughModels` and `config::AdminAddr`.

### Changed

- **Breaking:** Guardrails now scan the Gemini passthrough, `POST /v1/embeddings` and the Jev passthrough under the route's `policy`, else `default`. A deployment that defines `default` scans these lanes after upgrading; give a route an `observe` policy or a policy with `scanners = []` to opt out. The Jev passthrough has no route and always scans under `default`.
- **Breaking:** `SYNAPSE_GUARDRAILS=required` is the default: the gateway refuses to start when the guardrails file is missing or a route or embedding alias names an undefined policy. Set `SYNAPSE_GUARDRAILS=optional` for the previous behaviour.
- **Breaking:** `SYNAPSE_PASSTHROUGH_MODELS=routed` is the default: the Gemini passthrough forwards only a route alias or a model that is a `vertex` leg of a route, and returns `404` otherwise. Set `SYNAPSE_PASSTHROUGH_MODELS=any` for the previous behaviour.
- **Breaking:** The A2A admin endpoints (`/internal/a2a/*`) listen on `SYNAPSE_ADMIN_ADDR`, default `127.0.0.1:8081`, instead of the API port. Set `SYNAPSE_ADMIN_ADDR=shared` for the previous behaviour.
- **Breaking:** The Gemini passthrough resolves a path model that is a route alias to that route first, and uses the route's leading `vertex` legs and policy. A deployment with a route named after a concrete model id now gets that route's legs and policy for that model, and `400` if the route has no leading `vertex` legs.
- **Breaking:** Single-forward passthrough actions (`countTokens`, `embedContent`, `predict` and every other non-generation action) go to the matched leg's model and region instead of the path model in the provider's default region. A route that lists `{ provider = "vertex", model = "gemini-2.5-flash", region = "us" }` sends `gemini-2.5-flash:countTokens` to the `us` location, not `global`.
- **Breaking:** The Gemini passthrough returns the gateway's own errors in Google's error shape (`error.status`, `error.details`) instead of the OpenAI shape. Upstream responses pass through unchanged.
- **Breaking:** The Gemini passthrough returns `400` for a path model with characters other than `A-Z a-z 0-9 . _ -`, or an action with characters other than `A-Z a-z`.
- **Breaking:** Library users: `GatewayMetrics::guard_scan` and `GatewayMetrics::guard_match` take a `lane` argument and a `direction` argument.
- **Breaking:** Library users: `GuardEngine::guard` and `GuardEngine::guard_segments` are replaced by the async `GuardEngine::screen`, which takes mutable text leaves (`guard::leaves`) and returns `guard::Screened`: the classifier's answer, when one ran, and the `GuardDecision` or error.
- **Breaking:** Library users: `FinishReason` has a `ContentFilter` variant and `StreamItem` has a `Blocked { policy, scanners }` variant, so exhaustive matches on either must handle them.
- **Breaking:** Startup fails when one reported scanner name is configured by several scanner tables with different actions.
- **Breaking:** Library users: `Config` has the public fields `guardrails_mode`, `passthrough_models` and `admin_addr`, and `RoutePlan` and `RoutingReport` have a public `guard` field (`masked` or `blocked`), so struct literals of these types must set them.
- **Breaking:** Library users: `GuardEngine::from_config` fails on a policy that startup rejects: `action = "mask"` on a scanner that cannot mask, an input-only scanner in `output_scanners`, or `output_holdback_chars = 0`.
- **Breaking:** A Gemini passthrough request that names a model id is screened under the policy of every route with a `vertex` leg for that model, not only the alphabetically first route's; a route without a policy adds `default`.
- **Breaking:** The Gemini passthrough scans every action except `countTokens` and `computeTokens`, including `embedContent` and `batchEmbedContents`, reading embedding `content` and each entry of a batch body's `requests`. Any other action, such as `predict`, scans every string value in its body except encoded media (`bytesBase64Encoded`, `gcsUri`, `inlineData`, `fileData`).
- **Breaking:** `synapse_guard_scans_total`, `synapse_guard_matches_total` and `synapse_guard_scan_duration_seconds` count the passthrough, embeddings and Jev lanes as well as chat, so totals and alert thresholds on them rise after upgrading. Filter on `{lane="chat"}` to reproduce the previous numbers.
- Relicensed from AGPL-3.0-only to MPL-2.0 (Mozilla Public License 2.0).

## [2.0.0] - 2026-09-29

## [0.5.38] - 2026-09-28

### Added

- `telemetry` module: `GatewayMetrics` (all gateway instruments, built from any
  OpenTelemetry `Meter`; `GatewayMetrics::noop()` records nothing),
  `seconds_histogram` and `SECONDS_BUCKETS`; with the `server` feature,
  `install` (Prometheus registry plus optional OTLP/HTTP reader),
  `MetricsExporter` and `metrics_router`. `CircuitBreaker::attach_metrics`
  records breaker and retry metrics for breakers built outside a `Catalog`.
- Jev router: routes with `strategy = "jev"` declare 2–10 difficulty tiers
  (`[routes."x".jev_router]` plus `[[routes."x".tiers]]`); TypeSafe Jev scores
  each request and Synapse serves it from the matching tier with its reasoning
  effort (`reasoning_effort` on OpenAI-compatible legs, `thinkingBudget` on
  native Vertex), escalating to harder tiers on failure and falling back to
  `default_tier` on low confidence, timeout, or Jev errors. `effort = "none"`
  sends nothing, so the model's default applies (dynamic thinking on Gemini
  2.5 Pro/Flash, which can cost more than `minimal`). Tier names must be
  printable ASCII; tier legs cannot use provider `typesafe`, and a `jev` route
  requires the `typesafe` provider under strict validation (under lenient
  validation it prunes inside tiers or downgrades to static). Per-request
  `routing_strategy: "static"` override; `x-synapse-tier`,
  `x-synapse-tier-decided`, `x-synapse-reasoning-effort` and
  `x-synapse-routing-degraded` response headers; `route_decision` ledger rows;
  a `synapse::routing` tracing event per planned request, plus a warning
  (`error.kind` and the HTTP status or timeout only) when a Jev call fails or
  times out;
  `synapse_routing_decisions_total` and
  `synapse_routing_decision_duration_seconds` metrics. `jev` routes never seed
  the Gemini passthrough fallback chain. Public API:
  `Gateway::chat_routed`, `GuardedStream::routing()`,
  `routing::jev_router::RoutingReport`, `RouteTable::jev_route`.

### Changed

- Every chat response now carries `x-synapse-routing` (`static` on plain
  routes).
- `routing_strategy` values other than `"static"` now return `400 Bad Request`
  on static routes. Previously the field was ignored.
- The standard lane now forwards a client-supplied `reasoning_effort` on every
  route. A client `"none"` or an unparseable value is not forwarded.
- `ChainLeg` gained a public `effort` field (never read from config), so
  struct literals outside the crate need `..Default::default()`.
- Metrics are recorded with OpenTelemetry (opentelemetry-rust 0.32) instead of
  the `metrics` crate. Prometheus output on `SYNAPSE_METRICS_ADDR` keeps the
  same series names and labels; setting `OTEL_EXPORTER_OTLP_ENDPOINT` also
  pushes them over OTLP/HTTP (every 60 seconds by default, tagged with
  `service.name` from `OTEL_SERVICE_NAME`). Embedders pass
  `GatewayBuilder::metrics` (default no-op); `LedgerHandle::spawn_with_metrics`,
  `FanoutLedger::with_metrics`, `GuardEngine::with_metrics` and
  `Catalog::attach_metrics` are the opt-ins for code built outside the builder.
  `ledger::connect::build_store` now takes the metrics as a second argument,
  and `GenAiSpan::emit_metrics` takes `(&GatewayMetrics, secs)`.
- A global `metrics` recorder installed by a host process no longer receives
  gateway series. In-process consumers must pass `GatewayBuilder::metrics` to
  keep recording them.
- Duration metrics (`*_duration_seconds`) are now histograms with second-based
  `_bucket` series instead of summaries; queries on `{quantile=...}` must move
  to `histogram_quantile(...)` over `_bucket`.
- Each metric is capped at 2000 label combinations (OpenTelemetry SDK default);
  overflow is folded into an `otel_metric_overflow="true"` series.
- `synapse_passthrough_total` from the Gemini passthrough now carries
  `provider="vertex"`, matching the Jev passthrough's label set.

### Fixed

- Grafana dashboard latency panels (`histogram_quantile` over
  `*_duration_seconds_bucket`) now show data; the previous exporter emitted
  summaries, so they were empty.

## [0.5.37] - 2026-09-26

### Added

- `SYNAPSE_PROVIDER_VALIDATION=lenient`: a route referencing a provider this
  process cannot build no longer has to stop the process. Unservable legs are
  dropped, each route keeps its remaining legs (so a route degrades to its
  fallback), and a route left with no legs disappears from the table — calling
  it is then a 404 rather than a crash. `strict` remains the default and is
  unchanged. Public API: `config::ProviderValidation`,
  `providers::unsatisfiable_providers`, `providers::Unsatisfiable`,
  `RouteTable::without_providers`, `EmbeddingRouteTable::without_providers`.

  Motivation: one `routes.toml` is commonly shared by a gateway and several
  in-process consumers. Adding a leg for the gateway then crashlooped every
  consumer that lacked that provider's credential — and a consumer running an
  older build crashed on the unrecognised provider id even with the credential
  present.

## [0.5.36] - 2026-09-23

### Fixed

- Jev hybrid extraction: a request carrying native-Vertex features (a `vertex`
  block) together with `extract` on a route that has no `vertex` leg now gets
  `400 Bad Request` before any upstream call, instead of silently degrading to
  an empty `answers` map. Mirrors the plain native-Vertex lane, which has
  always 4xx'd in that situation.
## [0.5.35] - 2026-09-23

### Added

- Jev hybrid extraction: a `jev` extension block may carry an `extract` spec
  (`candidates` gated by `noul` questions, `floor`, `prompt` template with
  `{{text}}`, `response_schema`). The gateway judges candidates with Jev and
  runs one schema-pinned chat extraction per survivor on the route's chat
  legs (per candidate, sequential). The response gains a `jev` block
  (`answers`, `survivors`, `degraded`) beside the OpenAI envelope;
  `choices[0].message.content` is a JSON map of candidate key → extraction.
  When every `typesafe` leg fails retryably, extraction runs ungated over all
  candidates with `degraded: true`. BREAKING (library): `Gateway::chat` now
  returns `ChatOutcome` (`Plain` | `Hybrid`) instead of `Completion`.
- TypeSafe System One (Jev) passthrough: `POST /typesafe/v1/systemone` forwards
  `{state, questions}` bodies verbatim to TypeSafe's API and meters usage from
  the response's `usage` block. Jev answers typed questions (choice / score /
  noul) with structured decisions and has no OpenAI-shaped equivalent, so no
  translation to `/v1/chat/completions` is attempted. Enabled when
  `TYPESAFE_API_KEY` is set; `TYPESAFE_BASE_URL` overrides the hosted endpoint.
- Jev chat lane: a route alias can list `typesafe` legs alongside chat legs,
  and a chat request carrying a `jev` extension block (typed `questions`,
  optional `state` override) is answered by TypeSafe System One — the
  decision arrives as JSON-encoded `answers` in the message content. When
  every `typesafe` leg fails retryably (429/408/5xx/transport) the remaining
  legs fall back to a normal chat completion (native-Vertex fallback when a
  `vertex` extension block is present); non-retryable TypeSafe errors abort.
  With `stream: true` the decision is a single SSE chunk. `typesafe` legs
  without a `jev` block are a clear 400, and referencing `typesafe` without
  `TYPESAFE_API_KEY` fails fast at startup.

### Changed

- The passthrough usage meter now records the lane's provider and op
  (`vertex`/`chat` for Gemini, `typesafe`/`systemone` for Jev) and understands
  both usage shapes: Vertex `usageMetadata` and TypeSafe
  `usage.{input,output}_tokens`.

## [0.5.34] - 2026-09-10

### Changed

- A2A static seed soft-skips agents whose `card_url` is unreachable or invalid
  after retries (warn + continue). Prevents CrashLoop deadlock when a peer
  agent (e.g. ploutonion) is still starting.

## [0.5.33] - 2026-09-03

## [0.5.32] - 2026-09-03

### Added

- `ai_task_type` on every ledger row: the kind of work the gateway performed,
  resolved from the `x-synapse-ai-task-type` header when supplied, else inferred
  from the request's route alias via the new `config/ai_task_types.toml` table
  (keyed by task type, so several aliases can share one), else `"simple"`.
  The file is optional and its path is set by `SYNAPSE_AI_TASK_TYPES_PATH`; an
  alias mapped to two task types fails at startup. Recorded as the
  `ai_task_type` column (SQLite and Postgres, backfilled on existing tables) and
  as `aiTaskType` on published Pub/Sub and SNS usage events. Library callers set
  `RequestCtx::ai_task_type`.

### Changed

- The streaming and Gemini-passthrough usage meters now take a single
  `Attribution` argument instead of six positional `Option<String>` parameters,
  where a swapped pair would compile cleanly and mis-attribute usage.

## [0.5.31] - 2026-09-03

### Added

- Optional `x-synapse-user-task-type` request header: a free-form caller-supplied
  classification of the work a request serves. Accepted on `/v1/chat/completions`
  (buffered and streaming), `/v1/embeddings`, and the Gemini-native passthrough,
  and propagated to the cost ledger as the `user_task_type` column (SQLite and
  Postgres, backfilled on existing tables) and as `userTaskType` on published
  Pub/Sub and SNS usage events. Kept off metrics and `gen_ai.*` spans to bound
  label cardinality. Library callers set `RequestCtx::user_task_type`.

## [0.5.30] - 2026-08-11

## [0.5.29] - 2026-08-11

## [0.5.27] - 2026-08-11

## [0.5.26] - 2026-08-11

## [0.5.25] - 2026-08-11

## [0.5.24] - 2026-08-07

## [0.5.23] - 2026-08-06

## [0.5.22] - 2026-07-30

### Fixed

- **`vertex.thinking_config` selects the native Vertex lane** — the extension
  was already parsed and applied on native requests, but lane classification
  only keyed off `cached_content` / `response_schema` / `gs://` media URIs.
  Requests that only set `thinking_config` (e.g. `thinkingBudget: 0` for
  cheap autocomplete) stayed on the standard lane, so the config was ignored.

## [0.5.21] - 2026-07-30

## [0.5.20] - 2026-07-30

### Changed

- **Default `config/{routes,pricing,guardrails}.toml`** — align with the
  shared cluster catalog: Gemini 3.5/3.6 pins + multi-region legs, cortex
  aliases (`graph-*`, `nl-*`, `vector-embed`), wine2o2/talos routes,
  `browser-agent` on `gemini-3.6-flash`, `scraped` policy, and
  `invisible_text` removed from `guardrails.default`.

## [0.5.19] - 2026-07-29

## [0.5.18] - 2026-07-29

### Added

- **Multi-region Vertex endpoint routing** — location ids `us` and `eu` resolve
  to `https://aiplatform.{us|eu}.rep.googleapis.com` with `locations/{us|eu}`
  (alongside existing `global` and single-region hosts). Shared by the native
  Vertex lane, genai Vertex provider, and Vertex embeddings.

## [0.5.17] - 2026-07-20

## [0.5.16] - 2026-07-20

### Added

- **Thread / message attribution** — `RequestCtx` and ledger `UsageEntry` /
  `UsageEvent` now carry optional `thread` / `message` (`threadId` /
  `messageId` on the published event), stamped from `x-synapse-thread` /
  `x-synapse-message` over HTTP. When `request_id` is unset, the gateway
  falls back to `message` so a chat turn correlates with usage rows.

## [0.5.15] - 2026-07-20

## [0.5.14] - 2026-07-18

## [0.5.12] - 2026-07-18

## [0.5.11] - 2026-07-16

## [0.5.10] - 2026-07-16

## [0.5.9] - 2026-07-08

## [0.5.7] - 2026-06-23

## [0.5.5] - 2026-06-23

## [0.5.4] - 2026-06-19

## [0.5.3] - 2026-06-19

### Added

- **Input guardrails** — policy config (TOML), scanner registry with bundle aliases,
  `GuardEngine` (compile, input extraction, decision, metrics), and `ContentBlocked`
  with an OpenAI-shaped 400 response.

## [0.5.2] - 2026-06-16

### Fixed

- **Native Vertex ADC token expiry (`401 ACCESS_TOKEN_EXPIRED`)** — `VertexAuth::
  from_adc` pinned a fixed 50-minute lifetime on each fetched bearer, but the GKE
  metadata server serves the same token until minutes before its ~1-hour expiry,
  so a token fetched late in its life was cached past expiry → Vertex 401s on the
  native lane for a ~40-minute window each cycle. The ADC credential is now built
  once and reused; `google-cloud-auth` refreshes internally and `access_token()`
  returns a currently-valid token, with only a short synapse-side TTL on top.

## [0.5.1] - 2026-06-16

### Fixed

- **Native Vertex lane dropped every SSE event under CRLF** — Vertex/gemini-3
  terminates `streamGenerateContent` (`?alt=sse`) events with `\r\n\r\n`, but the
  stream parser only split on `\n\n`, so no event boundary was ever found: the
  whole response was buffered and discarded, yielding empty content and 0 tokens
  on every native-lane call (schema-constrained structuring, `/extract`, the
  organisations resolver/verifier). The boundary scanner now matches both `\n\n`
  and `\r\n\r\n`.

## [0.5.0] - 2026-06-15

### Added

- **Per-leg Vertex region** — a route leg may now carry an optional `region`
  (`{ provider = "vertex", model = "gemini-3.1-pro-preview", region = "global" }`).
  The native Vertex lane uses it to pick both the API host and the
  `locations/{region}` path, falling back to the provider's configured region
  (env `VERTEX_LOCATION`) when unset — so a model can be pinned to the region
  that serves it without a process-wide env change.
- **Native Vertex thinking/token controls** — the native Vertex lane now emits
  `generationConfig.maxOutputTokens` from `ChatRequest.max_tokens` (previously
  dropped on this lane) and a new `VertexExt.thinking_config` passthrough for
  `generationConfig.thinkingConfig` (e.g. `{"thinkingLevel":"low"}` for Gemini 3,
  `{"thinkingBudget":N}` for Gemini 2.5). Without these, a thinking model under a
  `responseSchema` can spend its whole output budget reasoning and return an
  empty body.

### Fixed

- **Thinking parts excluded from content** — `parse_response` and
  `vertex_chunk_to_items` now skip Vertex parts flagged `"thought": true`, so a
  thinking model's reasoning no longer pollutes (or, under structured output,
  invalidates) the emitted text.

## [0.4.1] - 2026-06-15

### Fixed

- **Pub/Sub ledger** — pass `&str` to `PubsubLedger::connect` when resolving the project from `vertex_project_from_env`.

## [0.4.0] - 2026-06-15

### Added

- **`VERTEX_PROJECT_ID` env var** — preferred over legacy `VERTEX_PROJECT` for native Vertex, Vertex embeddings, and Pub/Sub ledger project resolution (`vertex_project_from_env`).

## [0.2.1] - 2026-06-14

### Added

- **Multimodal message content** — OpenAI-style `message.content` arrays (text, `image_url`, `inline_data`) are mapped to genai and native Vertex parts, enabling PDF/image inputs for embedded callers such as wine2o2.
- **`Catalog::from_map`** — construct a provider catalog from pre-built providers (tests and embedders).
- **`response_format` in genai lane** — `json_object` and `json_schema` are forwarded through genai `ChatOptions` for structured output.

## [0.2.0] - 2026-06-11

### Added

- **Embeddings endpoint** — OpenAI-compatible `POST /v1/embeddings` routing a model alias through dimension-pinned fallback legs to native **Vertex AI** (`:predict`) or **OpenAI-compatible** embedding models. The per-alias declared `dimensions` is pinned on every leg (Vertex `outputDimensionality` / OpenAI `dimensions`) so fallback never changes vector length. Tenant/workspace attribution and a cost element are recorded to the ledger (`op:"embedding"`, `output_tokens:0`; unpriced embeddings default to `$0.10`/1M via `SYNAPSE_EMBED_DEFAULT_INPUT_PRICE_PER_MTOK`). Adds the in-process `Gateway::embed()` method and `synapse_embeddings_total` / `synapse_embedding_duration_seconds` metrics.
- **Configurable Vertex region** — `VERTEX_LOCATION` (default `global`) selects the Vertex endpoint for the native lane.

## [0.1.0] - 2026-06-10

### Added

- **OpenAI-compatible gateway** — `POST /v1/chat/completions` and `GET /v1/models`, so existing OpenAI SDKs work unchanged.
- **Dual-lane routing** — a *standard lane* via the [`genai`](https://crates.io/crates/genai) crate (OpenAI, Qwen/DashScope, and any OpenAI-compatible endpoint) and a *native Vertex AI lane* (raw Vertex REST) preserving `cachedContent` context caching, `gs://` Cloud Storage media URIs, and strict `responseSchema` constrained decoding.
- **Config-driven fallback chains** with per-leg circuit breakers and retry classification.
- **Real token-by-token streaming** — every request streams from upstream internally; `stream: true` returns OpenAI-compatible SSE (`chat.completion.chunk` … `data: [DONE]`), while non-streaming clients get the same response buffered (retaining full chain fallback, including on mid-stream failures).
- **Tool / function calling on both lanes** — OpenAI `tools` / `tool_choice` in; `tool_calls` + `finish_reason: "tool_calls"` out; streamed as indexed deltas, reassembled for buffered responses.
- **First-chunk and idle stream timeouts** with fallback (`SYNAPSE_REQUEST_TIMEOUT_SECS`, `SYNAPSE_STREAM_IDLE_TIMEOUT_SECS`).
- **Multi-sink cost ledger** — a `FanoutLedger` records each usage event to every configured sink concurrently; backends: SQLite, Postgres, Google Cloud Pub/Sub, and AWS SNS (`SYNAPSE_LEDGER_BACKENDS`). Cloud backends publish a talos-aligned `UsageEvent` and are feature-gated.
- **Per-tenant cost accounting** — a static pricing table plus the durable ledger, attributed via `x-synapse-tenant` / `x-synapse-workspace`.
- **Observability** — `gen_ai.*` OpenTelemetry span attributes and a Prometheus pull endpoint on every request.
- **Embeddable library** — `synapse::gateway::Gateway` (builder + in-process `chat()` / `chat_stream()`); the axum HTTP server and Prometheus exporter are behind a default-on `server` feature, so the engine can be embedded with `default-features = false`. See `examples/embed.rs`.

[Unreleased]: https://github.com/sustentabilitas/synapse-gateway/compare/v0.4.1...HEAD
[0.4.1]: https://github.com/sustentabilitas/synapse-gateway/releases/tag/v0.4.1
[0.4.0]: https://github.com/sustentabilitas/synapse-gateway/releases/tag/v0.4.0
[0.2.1]: https://github.com/sustentabilitas/synapse-gateway/releases/tag/v0.2.1
[0.2.0]: https://github.com/sustentabilitas/synapse-gateway/releases/tag/v0.2.0
[0.1.0]: https://github.com/sustentabilitas/synapse-gateway/releases/tag/v0.1.0
