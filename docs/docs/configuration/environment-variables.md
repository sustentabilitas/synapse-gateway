---
sidebar_position: 1
title: Environment variables
description: Every environment variable the Synapse gateway reads, with its default and what it controls.
---

You configure the Synapse gateway binary with environment variables, plus the TOML files
whose paths some of them set. Environment variables themselves are read once at process startup,
whereas the TOML files they point to (and Kubernetes CRDs when `SYNAPSE_K8S_WATCH=true`) can be
hot-reloaded atomically at runtime without restarting; see
[Kubernetes and hot-reload](../deployment/kubernetes-and-hot-reload.md).

## Server

| Variable | Default | Description |
|---|---|---|
| `SYNAPSE_ADDR` | `0.0.0.0:8080` | Address and port of the API: every HTTP endpoint except metrics. |
| `SYNAPSE_ADMIN_ADDR` | `127.0.0.1:8081` | Address and port of the internal admin endpoints (`/internal/reload`, `/internal/reload/status`, `/internal/a2a/*`, `/internal/mcp/*`). `shared` serves them on `SYNAPSE_ADDR` behind `GatewayAuth` instead. Dedicated admin listeners have no authentication: keep this address private. |
| `SYNAPSE_METRICS_ADDR` | `0.0.0.0:9090` | Address and port of the Prometheus endpoint, `GET /metrics`. Must be an IP address and port; a host name fails at startup. |

## Configuration files

Relative paths resolve against the gateway's working directory. In the Docker image that is
`/app`, so the defaults point at the files in `/app/config`.

| Variable | Default | Description |
|---|---|---|
| `SYNAPSE_ROUTES_PATH` | `config/routes.toml` | Route aliases, their legs and tiers. Required unless `SYNAPSE_K8S_WATCH=true`. See [Routes](routes.md). |
| `SYNAPSE_PRICING_PATH` | `config/pricing.toml` | Prices per `provider:model`, used to cost ledger rows. Required unless `SYNAPSE_K8S_WATCH=true`. See [Pricing](pricing.md). |
| `SYNAPSE_GUARDRAILS_PATH` | `config/guardrails.toml` | Guardrail policies. Required unless `SYNAPSE_GUARDRAILS=optional` or `SynapseGuardrailPolicy` CRDs supply the policies. See [Guardrails policy](guardrails-policy.md). |
| `SYNAPSE_HARNESSES_PATH` | `config/harnesses.toml` | UHP runtime base catalog (`[bases]`), harness seeds (`[harnesses]`), and 2D `(profile × tier)` routing tables (`[harness_routes]`). Optional. See [Jev 2D harness router](../guides/jev-harness-router.md). |
| `SYNAPSE_AI_TASK_TYPES_PATH` | `config/ai_task_types.toml` | Maps route aliases to the AI task type recorded on ledger rows. Optional: without the file, every request records `simple`. See [AI task types](../guides/tenant-attribution.md#ai-task-types). |
| `SYNAPSE_A2A_PATH` | `config/a2a.toml` | Seed file for the in-memory A2A agent registry served on the API port (public routes) and `SYNAPSE_ADMIN_ADDR` (admin routes). Optional: without the file, the registry starts empty. |
| `SYNAPSE_MCP_PATH` | `config/mcp.toml` | Seed file for the in-memory MCP server registry (`GET /mcp/servers`, `/mcp/{server}`, and `/internal/mcp/servers`), supporting `${ENV_VAR}` outbound header credential expansion (`$${LITERAL}` escaping). Optional: without the file, the registry starts empty; if present with unset/empty `${ENV_VAR}` references, startup fails fast. See [MCP registration](../synapse-family/mcp/registration.md). |
| `SYNAPSE_ACCESS_POLICY_PATH` | `config/access_policy.toml` | Declarative default-deny RBAC policy governing MCP servers/tools and A2A peer agents. Behavior when absent depends on `SYNAPSE_ACCESS_POLICY_MODE`. See [Access policy (RBAC)](access-policy.md). |
| `SYNAPSE_EXTENSIONS_PATH` | `config/extensions.toml` | External synchronous Service Extensions (`webhook` and `envoy_http` policy callouts) across Model, MCP, and A2A surfaces. Behavior when absent depends on `SYNAPSE_EXTENSIONS_MODE`. See [Service extensions](service-extensions.md). |
| `SYNAPSE_QUOTAS_PATH` | `config/quotas.toml` | Declarative rate limits, concurrency caps, and rolling USD spend quotas across Model, MCP, and A2A surfaces. Behavior when absent depends on `SYNAPSE_QUOTAS_MODE`. See [Quotas and rate limiting](quotas-and-rate-limiting.md). |

## Hot-reload, Kubernetes CRDs, and shutdown {#hot-reload-and-kubernetes-crds}

See [Kubernetes and hot-reload](../deployment/kubernetes-and-hot-reload.md) for architecture,
precedence rules, and manifests.

| Variable | Default | Description |
|---|---|---|
| `SYNAPSE_CONFIG_WATCH` | `false` | `true` (or `1`) polls all ten configuration file paths (following Kubernetes ConfigMap `..data` symlinks) and triggers an atomic hot-reload whenever their content fingerprint changes. Unknown boolean strings fail startup. |
| `SYNAPSE_CONFIG_WATCH_INTERVAL_SECS` | `5` | Polling interval in seconds for `SYNAPSE_CONFIG_WATCH` (`>= 1`; `0` or non-integers fail startup). |
| `SYNAPSE_K8S_WATCH` | `false` | `true` (or `1`) performs an initial blocking list sync and starts live NDJSON watches for `synapse.sustentabilitas.io/v1alpha1` CRDs (`SynapseRoute`, `SynapseGuardrailPolicy`, `SynapseAccessPolicy`, `SynapseMcpServer`, `SynapseA2aAgent`, `SynapseQuotaPolicy`). |
| `SYNAPSE_K8S_API_URL` | `https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT` | Explicit `http://` or `https://` Kubernetes API server base URL (no userinfo, query, or fragment). Required when `SYNAPSE_K8S_WATCH=true` outside a cluster without `KUBERNETES_SERVICE_HOST`. |
| `SYNAPSE_K8S_NAMESPACE` | ServiceAccount namespace or `default` | Single namespace to watch, or `*` for cluster-wide watches across all namespaces. When unset, reads `/var/run/secrets/kubernetes.io/serviceaccount/namespace`, falling back to `default`. |
| `SYNAPSE_K8S_TOKEN_PATH` | `/var/run/secrets/kubernetes.io/serviceaccount/token` | Projected ServiceAccount bearer token file re-read from disk before every Kubernetes API request. |
| `SYNAPSE_K8S_CA_PATH` | `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt` | PEM CA certificate bundle used to verify the Kubernetes API server on `https://` connections. |
| `SYNAPSE_SHUTDOWN_TIMEOUT_SECS` | `30` | Maximum seconds (`1..=3600`) on `SIGTERM` or `SIGINT` to drain in-flight HTTP/TLS streams, stop background watchers, flush queued cost-ledger rows (`LedgerHandle::shutdown`), and flush buffered OpenTelemetry spans (`TracerHandle::shutdown_async`). |

## Providers

| Variable | Default | Description |
|---|---|---|
| `SYNAPSE_PROVIDER_VALIDATION` | `strict` | What to do when a route references a provider this process cannot build, because its credential is unset or the id is unknown. `strict` refuses to start. `lenient` drops those legs, removes routes left with no legs, and starts. Any value other than `lenient` means `strict`. |
| `SYNAPSE_GUARDRAILS` | `required` | `required` refuses to start when the guardrails file is missing, or when a route, embedding alias, A2A agent (`a2a.toml`), or MCP server (`mcp.toml`) names a policy the file does not define. `optional` starts with guardrails off when the file is missing, and logs a warning for each undefined policy. Any value other than `optional` means `required`. |
| `SYNAPSE_ACCESS_POLICY_MODE` | `optional` | Controls RBAC enforcement for `SYNAPSE_ACCESS_POLICY_PATH`: `disabled` ignores the file and allows all authenticated MCP/A2A access; `optional` runs permissively when the file is absent and enforces strict default-deny when present; `required` refuses to start if the file is missing or invalid and enforces strict default-deny. An unknown value stops the gateway at startup. See [Access policy (RBAC)](access-policy.md). |
| `SYNAPSE_EXTENSIONS_MODE` | `optional` | Controls loading of `SYNAPSE_EXTENSIONS_PATH`: `disabled` ignores the file and disables service extensions; `optional` runs without extensions when the file is genuinely absent, parses and enforces when present, and fails closed on broken symlinks, directories, or permission errors; `required` refuses to start if the file is missing or invalid. An unknown value stops the gateway at startup. See [Service extensions](service-extensions.md). |
| `SYNAPSE_QUOTAS_MODE` | `optional` | Controls loading of `SYNAPSE_QUOTAS_PATH` and `SynapseQuotaPolicy` CRDs: `disabled` bypasses all rate limits and quotas; `optional` runs without quotas when neither file nor CRD exists, enforces when present, and fails closed on broken symlinks, directories, or permission errors; `required` refuses to start if neither file nor CRD exists. An unknown value stops the gateway at startup. See [Quotas and rate limiting](quotas-and-rate-limiting.md). |
| `SYNAPSE_PASSTHROUGH_MODELS` | `routed` | `routed` makes the Gemini passthrough forward only a route alias or a model that is a `vertex` leg of a route; anything else gets `404`. `any` forwards unknown models as a single leg. Any value other than `any` means `routed`. |

Each provider reads its own credential and endpoint variables. The table lists them; see
[Providers](providers.md) for which are required and how validation treats them.

| Variable | Default | Used by |
|---|---|---|
| `VERTEX_PROJECT_ID` | — | `vertex` and `[guardrails.<name>.model_armor]`: default Google Cloud project ID. |
| `VERTEX_PROJECT` | — | `vertex` and `[guardrails.<name>.model_armor]`: legacy spelling, read only when `VERTEX_PROJECT_ID` is unset. |
| `VERTEX_LOCATION` | `global` | `vertex` and `[guardrails.<name>.model_armor]`: location for native Vertex legs without a `region`, Vertex embeddings, and regional Model Armor templates (Model Armor requires a regional location `!= "global"`). |
| `GOOGLE_APPLICATION_CREDENTIALS` | — | `vertex` and `[guardrails.<name>.model_armor]`: path to a service-account key, read by Application Default Credentials. |
| `OPENAI_API_KEY` | — | `openai`: API key. |
| `OPENAI_BASE_URL` | `https://api.openai.com/v1` | `openai`: API base URL. |
| `DASHSCOPE_API_KEY` | — | `qwen`: DashScope API key. |
| `DASHSCOPE_BASE_URL` | `https://dashscope-intl.aliyuncs.com/compatible-mode/v1` | `qwen`: API base URL. |
| `OAI_COMPAT_BASE_URL` | — | `oai_compat`: base URL of your OpenAI-compatible server. |
| `OAI_COMPAT_API_KEY` | — | `oai_compat`: API key, if your server needs one. |
| `TYPESAFE_API_KEY` | — | `typesafe` legs, `strategy = "jev"` routes and the `/typesafe/v1/systemone` passthrough. |
| `TYPESAFE_BASE_URL` | `https://api.typesafe.ai` | TypeSafe API base URL, for self-hosted deployments and tests. |

## Streaming and timeouts

| Variable | Default | Description |
|---|---|---|
| `SYNAPSE_REQUEST_TIMEOUT_SECS` | `120` | Maximum time, in seconds, for a leg to produce its first chunk on the standard lane. A leg that misses it is abandoned and the next leg is tried. The same value is the HTTP timeout of every provider call, covering the whole response. |
| `SYNAPSE_STREAM_IDLE_TIMEOUT_SECS` | `60` | Maximum gap, in seconds, between two chunks for non-streaming requests on the standard lane. A leg that stalls this long fails, and the next leg is tried. Streaming requests have no idle timeout once their first chunk arrives. See [Timeouts](../guides/streaming-and-tools.md#timeouts). |

Both values must be whole numbers; anything else stops the gateway at startup. The native
Vertex lane has no first-chunk or idle timeout: only the provider HTTP timeout bounds it.

## Ledger

| Variable | Default | Description |
|---|---|---|
| `SYNAPSE_LEDGER_BACKENDS` | `sqlite` | Comma-separated ledger sinks: `sqlite`, `postgres`, `pubsub`, `sns`. Every usage event goes to every sink. An unknown or repeated name stops the gateway at startup. |
| `SYNAPSE_LEDGER_BACKEND` | — | A single sink, read only when `SYNAPSE_LEDGER_BACKENDS` is unset. |
| `SYNAPSE_LEDGER_SQLITE_DSN` | `sqlite://synapse.db?mode=rwc` | SQLite database. Falls back to `SYNAPSE_LEDGER_DSN`, then the default, a `synapse.db` file in the working directory. |
| `SYNAPSE_LEDGER_POSTGRES_DSN` | — | Postgres connection string. Falls back to `SYNAPSE_LEDGER_DSN`. Required for the `postgres` sink. |
| `SYNAPSE_LEDGER_DSN` | — | Legacy DSN shared by the SQLite and Postgres sinks. Prefer the per-sink variables. |
| `SYNAPSE_LEDGER_PUBSUB_TOPIC` | — | Google Cloud Pub/Sub topic ID. Required for the `pubsub` sink. |
| `SYNAPSE_LEDGER_PUBSUB_PROJECT` | — | Project of the Pub/Sub topic. Falls back to `VERTEX_PROJECT_ID`, then `VERTEX_PROJECT`. |
| `SYNAPSE_LEDGER_SNS_TOPIC_ARN` | — | AWS SNS topic ARN. Required for the `sns` sink. |
| `SYNAPSE_LEDGER_SNS_REGION` | — | AWS region of the topic. Without it, the AWS SDK's default region chain applies. |
| `SYNAPSE_EMBED_DEFAULT_INPUT_PRICE_PER_MTOK` | `0.10` | USD per 1,000,000 input tokens for embedding models without an entry in `pricing.toml`. An unparseable value means `0.10`. |
| `SYNAPSE_QUOTA_SYNC_SECS` | `10` | Background Postgres fleet-spend synchronization interval in seconds (`0..=3600`; `0` disables database spend sync; values outside `0..=3600` or non-integers fail startup). Active when the `postgres` ledger sink connects. See [Multi-replica fleet spend sync](quotas-and-rate-limiting.md#postgres-fleet-spend-sync). |

The `postgres`, `pubsub` and `sns` sinks need the Cargo features `ledger-postgres`,
`ledger-pubsub` and `ledger-sns`; the Docker image includes all of them. A sink whose
feature is missing, or that cannot connect at startup, is logged and skipped. If no sink
connects, the gateway still starts and serves requests without recording usage. See the
[cost ledger guide](../guides/cost-ledger.md) for what each sink receives and how reliable
delivery is.

## Tenancy

| Variable | Default | Description |
|---|---|---|
| `SYNAPSE_DEFAULT_TENANT` | `unattributed` | Tenant recorded for requests without an `x-synapse-tenant` header. |

See [Tenant attribution](../guides/tenant-attribution.md) for the attribution headers.

## A2A durable tasks {#a2a-durable-tasks}

See [Ambient agents](../overview/ambient-agents.md) for the lifecycle, the lease model, and the
human-in-the-loop interactions these variables configure.

| Variable | Default | Description |
|---|---|---|
| `SYNAPSE_TASKS_MODE` | `disabled` | Startup mode for the durable A2A task store: `disabled` (today's behavior — no store, no id rewriting, no record), `mirror` (records state transitions and fires push notifications; no event log, no resumability, no approval gate), or `broker` (adds the event log, resumable streams, and approval gating). Unknown values stop the gateway at startup. |
| `SYNAPSE_TASKS_BACKEND` | — | Task store backend: `sqlite` or `postgres`. Required unless `SYNAPSE_TASKS_MODE=disabled`. A value naming a backend this binary was not compiled with, or that does not support `broker` mode when `SYNAPSE_TASKS_MODE=broker` is set, stops the gateway at startup. |
| `SYNAPSE_TASKS_DSN` | — | Connection string for the task store — its own pool, independent of `SYNAPSE_LEDGER_*`'s. |
| `SYNAPSE_TASKS_LEASE_TTL_SECS` | `30` | How long, in seconds, a replica's claim on a task's lease stays valid before another replica may reclaim it. |
| `SYNAPSE_TASKS_HEARTBEAT_SECS` | `10` | How often, in seconds, a held lease is renewed. Clamped to at most a third of `SYNAPSE_TASKS_LEASE_TTL_SECS`; a value above that ceiling (or `0`) has no additional effect beyond the ceiling itself. |
| `SYNAPSE_TASKS_TAIL_POLL_MS` | `250` | Polling interval, in milliseconds, used to tail another replica's live stream from the store when the serving replica does not hold the upstream connection itself. |
| `SYNAPSE_TASKS_MAX_EVENTS_PER_TASK` | `10000` | Per-task cap on the event log. On breach, the log stops appending and records one `truncated` marker event; the stream already reaching the client continues uninterrupted. |
| `SYNAPSE_TASKS_EVENT_RETENTION_SECS` | `604800` | Configured retention window, in seconds, for a terminal task's events. No background sweep in this codebase currently reads this setting to delete anything — it is accepted at startup but not yet enforced. |
| `SYNAPSE_TASKS_APPROVAL_TTL_SECS` | `86400` | Deadline, in seconds, for a parked approval. Past it, the task moves to `Rejected` with `failure_reason = "approval_expired"`. |
| `SYNAPSE_TASKS_PUSH_ALLOWLIST` | — | Comma-separated hostnames exempt from the push-notification SSRF guard, which otherwise refuses private, loopback, link-local, and shared-address-space/CGNAT (`100.64.0.0/10`) targets. An empty entry (a stray or trailing comma) or an entry containing whitespace stops the gateway at startup. |

The task admin routes (`GET /internal/tasks`, `GET /internal/tasks/{id}`,
`POST /internal/tasks/{id}/{cancel,approve,reject}`) are mounted on whichever admin router this
process runs, exactly like every other admin route: on the default dedicated listener
(`SYNAPSE_ADMIN_ADDR` unset) they carry no cryptographic authentication, only the same legacy
`x-synapse-*` header fallback every other dedicated-listener admin route already has. Configuring
a guardrail scanner with `action = "approve"`, or an A2A agent with `requiresApproval: true`,
while the admin router stays on its dedicated listener is a **boot failure** — an unauthenticated
approval gate is refused outright rather than served; `SYNAPSE_ADMIN_ADDR=shared` is what lets it
inherit `GatewayAuth`. Without such a scanner or agent configured, nothing forces
`SYNAPSE_ADMIN_ADDR=shared`, and the (read-only, for that case) admin routes keep the same
dedicated-listener trust model as `/internal/reload`. The dispatcher and reaper background
workers poll every 5 seconds and bound their own outbound calls at 30 and 120 seconds
respectively — both hardcoded in `main.rs`, not environment variables, unlike every variable above.

## Telemetry

See [Metrics](../operating/metrics.md), [Logging](../operating/logging.md), and
[Tracing](../operating/tracing.md).

| Variable | Default | Description |
|---|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | — | Base `http://` or `https://` URL of an OpenTelemetry collector, such as `http://otel-collector:4318` (non-empty host; no userinfo, query, or fragment). When set, pushes metrics over OTLP/HTTP to `<endpoint>/v1/metrics` and distributed trace spans over OTLP/HTTP to `<endpoint>/v1/traces` (unless overridden by `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`). `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` is not read. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | — | Explicit full OTLP/HTTP traces URL (`http://` or `https://`; no userinfo, query, or fragment). Takes precedence over `<OTEL_EXPORTER_OTLP_ENDPOINT>/v1/traces` for trace export. |
| `OTEL_SERVICE_NAME` | `synapse-gateway` | `service.name` OpenTelemetry resource attribute on exported metrics and trace spans. |
| `OTEL_TRACES_SAMPLER` | `always_on` | Trace sampling strategy: `always_on`, `always_off`, `traceidratio`, `parentbased_always_on`, `parentbased_always_off`, or `parentbased_traceidratio`. Unknown values stop the gateway at startup. |
| `OTEL_TRACES_SAMPLER_ARG` | `1.0` | Sampling ratio in `0.0..=1.0` for `traceidratio` and `parentbased_traceidratio`. Non-finite or out-of-range values stop the gateway at startup. |
| `OTEL_METRIC_EXPORT_INTERVAL` | `60000` | OTLP metric push interval in milliseconds, read by the OpenTelemetry SDK. |
| `SYNAPSE_LOG_FORMAT` | `text` | Log output format: `text` or single-line structured `json` (with `span: { name: "request", trace_id, span_id, request_id }`). Unknown values stop the gateway at startup. |
| `SYNAPSE_ACCESS_LOG` | `false` | `true` (or `1`) emits one metadata-only `INFO` HTTP access log line under target `synapse::access` per request (excluding `/health` and `/metrics`). Unknown boolean strings stop the gateway at startup. |
| `RUST_LOG` | `info` | Log filter, for example `info` or `synapse=debug`. |

Prometheus scraping on `SYNAPSE_METRICS_ADDR`, W3C `traceparent` / `tracestate` propagation, and
`x-trace-id` response headers work whether or not OTLP export is configured.
