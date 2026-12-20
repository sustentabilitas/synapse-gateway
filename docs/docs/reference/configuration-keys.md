---
sidebar_position: 2
title: Configuration keys
description: Every key of every gateway configuration file, with its type, whether it is required and its default.
---

This page lists every key the gateway reads from its TOML files, on one page for lookup. The
[configuration pages](../configuration/environment-variables.md) explain what the keys do and
how they combine; each section below links to its page.

The gateway loads every file at startup and can hot-reload all of them atomically at runtime
without dropping in-flight streams via `POST /internal/reload`, `SIGHUP`,
`SYNAPSE_CONFIG_WATCH=true` (polling every `SYNAPSE_CONFIG_WATCH_INTERVAL_SECS`), or the Kubernetes
CRD Watch controller (`SYNAPSE_K8S_WATCH=true`, configured with `SYNAPSE_K8S_API_URL`,
`SYNAPSE_K8S_NAMESPACE`, `SYNAPSE_K8S_TOKEN_PATH`, and `SYNAPSE_K8S_CA_PATH`), and drains cleanly on
`SIGTERM` within `SYNAPSE_SHUTDOWN_TIMEOUT_SECS`; see
[Kubernetes and hot-reload](../deployment/kubernetes-and-hot-reload.md). Except in
`access_policy.toml`, `extensions.toml`, `quotas.toml`, and `[guardrails.<name>.model_armor]`
(which use `deny_unknown_fields` and reject unknown keys), keys the gateway doesn't know are
ignored without an error, so a misspelled optional key silently has no effect.

## Files

| File | Path variable | Default path | If the file is missing |
|---|---|---|---|
| `routes.toml` | `SYNAPSE_ROUTES_PATH` | `config/routes.toml` | The gateway doesn't start (unless `SYNAPSE_K8S_WATCH=true`, which starts with an empty base table overlaid by `SynapseRoute` CRDs). |
| `pricing.toml` | `SYNAPSE_PRICING_PATH` | `config/pricing.toml` | The gateway doesn't start (unless `SYNAPSE_K8S_WATCH=true`). |
| `guardrails.toml` | `SYNAPSE_GUARDRAILS_PATH` | `config/guardrails.toml` | The gateway doesn't start, unless `SYNAPSE_GUARDRAILS=optional` (guardrails off) or `SynapseGuardrailPolicy` CRDs supply the required policies. |
| `harnesses.toml` | `SYNAPSE_HARNESSES_PATH` | `config/harnesses.toml` | No UHP harness seeds or 2D harness routes are loaded. See [Jev 2D harness router](../guides/jev-harness-router.md). |
| `ai_task_types.toml` | `SYNAPSE_AI_TASK_TYPES_PATH` | `config/ai_task_types.toml` | Every request records the AI task type `simple` (unless overridden by `x-synapse-ai-task-type` or `SynapseRoute.spec.aiTaskType`). |
| `a2a.toml` | `SYNAPSE_A2A_PATH` | `config/a2a.toml` | The A2A registry starts empty (unless populated by `SynapseA2aAgent` CRDs). |
| `mcp.toml` | `SYNAPSE_MCP_PATH` | `config/mcp.toml` | The MCP registry starts empty (unless populated by `SynapseMcpServer` CRDs). |
| `access_policy.toml` | `SYNAPSE_ACCESS_POLICY_PATH` | `config/access_policy.toml` | Permissive under `SYNAPSE_ACCESS_POLICY_MODE=optional` (default) or `disabled` unless a `SynapseAccessPolicy` CRD is present; refuses to start under `required` if neither file nor CRD exists. |
| `extensions.toml` | `SYNAPSE_EXTENSIONS_PATH` | `config/extensions.toml` | Runs without extensions under `SYNAPSE_EXTENSIONS_MODE=optional` (default) or `disabled`; refuses to start under `required` (and fails closed on broken symlinks, directories, or permission errors). |
| `quotas.toml` | `SYNAPSE_QUOTAS_PATH` | `config/quotas.toml` | Runs without rate limits or quotas under `SYNAPSE_QUOTAS_MODE=optional` (default) or `disabled` unless a `SynapseQuotaPolicy` CRD is present; refuses to start under `required` if neither file nor CRD exists (and fails closed on broken symlinks, directories, or permission errors). See [Quotas and rate limiting](../configuration/quotas-and-rate-limiting.md). |

A file that exists but doesn't parse, or fails validation, stops the gateway at startup (or rejects
a candidate hot-reload with `422 Unprocessable Entity` while keeping the active snapshot serving)
with a message naming the problem. Process-level logging and OpenTelemetry trace/metric export are
configured via environment variables (`SYNAPSE_LOG_FORMAT`, `SYNAPSE_ACCESS_LOG`,
`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `OTEL_SERVICE_NAME`,
`OTEL_TRACES_SAMPLER`, and `OTEL_TRACES_SAMPLER_ARG`); see
[Environment variables](../configuration/environment-variables.md#telemetry) and
[Tracing](../operating/tracing.md).

## `routes.toml`

Chat routes and embedding aliases. See [Routes](../configuration/routes.md).

The file must contain a `routes` table, even if every alias you need is an embedding alias. A
file with only `[embeddings.*]` tables fails to load.

### `[routes."<alias>"]`

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `legs` | array of leg tables | Yes, on static routes | — | The fallback chain. Must be absent or empty on a `jev` route. |
| `strategy` | string | No | `"static"` | `"static"` or `"jev"`. |
| `policy` | string | No | the `default` policy | Guardrail policy name from `guardrails.toml`. |
| `jev_router` | table | Yes, on `jev` routes | — | Decision settings. See [below](#routesaliasjev_router). |
| `tiers` | array of tier tables | Yes, on `jev` routes | — | 2 to 10 tiers, easiest first. See [below](#routesaliastiers). |

### Leg table

Used in `legs`, in each tier's `legs`, and in embedding aliases.

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `provider` | string | Yes | — | `vertex`, `openai`, `qwen`, `oai_compat` or `typesafe`. Embedding legs support `vertex` and `openai`. See [Providers](../configuration/providers.md). |
| `model` | string | Yes | — | The provider's model name, sent as is. |
| `region` | string | No | `VERTEX_LOCATION` | Vertex location for this leg on the native Vertex lane. Ignored elsewhere. |

### `[routes."<alias>".jev_router]`

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `default_tier` | string | Yes | — | Tier used when Jev can't decide. Must name a tier. |
| `model` | string | No | `"jev-latest"` | Jev model that makes the decision. |
| `timeout_ms` | integer | No | `400` | Decision time limit in milliseconds. Greater than 0. |
| `min_confidence` | float | No | `0.5` | Below this confidence, `default_tier` serves. 0 to 1. |
| `reasoning_threshold` | float | No | `0.7` | At or above this, the effort is raised one step. 0 to 1. |

See [`jev_router` keys](../configuration/routes.md#jev_router-keys).

### `[[routes."<alias>".tiers]]`

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `name` | string | Yes | — | Unique, non-empty, printable ASCII. |
| `description` | string | Yes | — | The work this tier suits. Non-empty. |
| `effort` | string | Yes | — | `none`, `minimal`, `low`, `medium`, `high`, `xhigh` or `max`. |
| `legs` | array of leg tables | Yes | — | At least one leg; no `typesafe` legs. |

See [Tier keys](../configuration/routes.md#tier-keys).

### `[embeddings."<alias>"]`

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `dimensions` | integer | Yes | — | Output vector size. Greater than 0. |
| `legs` | array of leg tables | Yes | — | At least one leg. |
| `policy` | string | No | the `default` policy | Guardrail policy name from `guardrails.toml`. |

See [Embedding aliases](../configuration/routes.md#embedding-aliases).

## `pricing.toml`

Prices for the cost ledger. See [Pricing](../configuration/pricing.md).

Every top-level key is a `"<provider>:<model>"` string, and its value is a table:

| Key | Type | Required | Description |
|---|---|---|---|
| `input` | float | Yes | USD per 1,000,000 input tokens. |
| `output` | float | Yes | USD per 1,000,000 output tokens. |

```toml
"openai:gpt-4o-mini" = { input = 0.15, output = 0.60 }
```

A top-level key whose value isn't such a table stops the gateway. An empty file is valid.

## `guardrails.toml`

Named guardrail policies. See [Guardrails policy](../configuration/guardrails-policy.md).

### `[guardrails.<name>]`

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `scanners` | array | Yes | — | Input scanner names, or scanner tables. Use `[]` for no input span scanning. |
| `mode` | string | No | `"block"` | `"block"` (enforce blocks and masks) or `"observe"` (dry-run). |
| `classifier` | table | No | — | TypeSafe Jev `noul` classifier table. See [Classifier](#guardrailsnameclassifier). |
| `model_armor` | table | No | — | Google Cloud Model Armor v1 sanitization table. See [Model Armor](#guardrailsnamemodel_armor). |
| `output_scanners` | array | No | `[]` | Output scanner names or tables applied to assistant replies on chat completions, A2A responses on `POST /a2a/agents/{id}`, and MCP tool results on `/mcp/{server}`. |
| `output_holdback_chars` | integer | No | `256` | Characters held back while scanning streamed chat replies (minimum `1`). |

### Scanner table

A scanner is a bare name, such as `"secrets"`, or a table:

| Key | Type | Used by | Description |
|---|---|---|---|
| `type` | string | every scanner | Required. The scanner name: `prompt_injection`, `role_override`, `secrets`, `pii`, `invisible_text`, `token_limit`, `ban_substrings`, `isolation_bypass`, `data_exfil` or `script_mix`. |
| `action` | string | every scanner | Optional. `"block"`, `"mask"` (valid on `secrets`, `pii`, `ban_substrings`) or `"log"`. Overrides the scanner's default severity. |
| `max_chars` | integer | `token_limit` | Required for `token_limit`. Maximum input length in characters. |
| `substrings` | array of strings | `ban_substrings` | Required for `ban_substrings`, non-empty. |
| `severity` | string | `ban_substrings` | `block` (default), `warn` or `info`. |
| `threshold` | integer | `script_mix` | Characters outside the dominant script before flagging. Default `2`. |

### `[guardrails.<name>.classifier]`

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `route` | string | Yes | — | Route alias in `routes.toml` whose `typesafe` legs evaluate the classifier questions. |
| `on_error` | string | No | `"allow"` | `"allow"` or `"block"` when every `typesafe` leg fails or returns a malformed response. |
| `questions.<q>.instructions` | string | Yes | — | Natural-language `noul` question evaluated by TypeSafe Jev against the post-mask input. |
| `questions.<q>.threshold` | float | Yes | — | Score threshold in `(0.0, 1.0]`. Scores `>= threshold` count as a match. |
| `questions.<q>.action` | string | No | `"block"` | `"block"` or `"log"`. (`"mask"` is not supported on classifier questions.) |

See [Scanners](../configuration/guardrails-policy.md#scanners) and
[Classifier](../configuration/guardrails-policy.md#classifier).

### `[guardrails.<name>.model_armor]` {#guardrailsnamemodel_armor}

Uses `deny_unknown_fields`: unknown keys stop startup. See
[Google Cloud Model Armor](../configuration/guardrails-policy.md#google-cloud-model-armor).

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `template` | string | Yes | — | Short template ID (`[A-Za-z0-9._-]+`) or full `"projects/<p>/locations/<l>/templates/<t>"` resource name. |
| `project` | string | Conditional | `VERTEX_PROJECT_ID` / `VERTEX_PROJECT` | GCP project ID when `template` is a short ID (if also set alongside a full resource name, must match). |
| `location` | string | Conditional | `VERTEX_LOCATION` | Regional GCP location (`!= "global"`). |
| `endpoint` | string | No | `"https://modelarmor.<location>.rep.googleapis.com"` | Base `http://` or `https://` endpoint URL override (non-empty host, no userinfo, query, or fragment). |
| `direction` | string | No | `"both"` | `"input"`, `"output"`, or `"both"`. |
| `sdp_action` | string | No | `"block"` | `"block"` or `"mask"` (applies SDP `deidentifyResult.data.text` in place when only SDP matched). |
| `on_error` | string | No | `"allow"` | `"allow"` or `"block"` (`503` `guard_unavailable` / SSE `guard_unavailable` / JSON-RPC `-32002` in `block` mode). |
| `timeout_ms` | integer | No | `5000` | Per-RPC HTTP timeout in milliseconds (`1..=60000`). |
| `stream_chunk_chars` | integer | No | `1024` | Coalesced character window size (`>= 64`) on streamed Chat SSE output. |

## `ai_task_types.toml`

Maps route aliases to the AI task type on ledger rows. See
[AI task types](../guides/tenant-attribution.md#ai-task-types).

Every top-level key is a task type name, and its value is an array of route aliases, chat or
embedding:

```toml
conversation = ["chat", "support-bot"]
extraction = ["invoice-extract"]
```

An alias listed under two task types stops the gateway. Aliases not listed resolve to `simple`.

## `a2a.toml`

Agents to register in the gateway's A2A registry at startup. Each agent is an `[[a2a_agents]]`
table:

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `id` | string | Yes | — | Registry id, used in `/a2a/agents/{id}/...` (`1..=128` `[A-Za-z0-9._-]` characters, not `.` or `..`). |
| `name` | string | Yes | — | Display name in the catalogue. |
| `description` | string | Yes | — | Description in the catalogue. |
| `endpoint_url` | string | Yes | — | Private or upstream absolute URL where the agent serves A2A. |
| `card_url` | string | Yes | — | Absolute URL of the agent's card. The gateway fetches it at startup. |
| `tags` | array of strings | No | `[]` | Catalogue tags. |
| `ttl_seconds` | integer | No | no expiry | Seconds after startup when the agent leaves the catalogue. |
| `policy` | string | No | the `default` policy | Guardrail policy name from `guardrails.toml` applied on `POST /a2a/agents/{id}`. |

```toml
[[a2a_agents]]
id = "invoice-agent"
name = "Invoice agent"
description = "Extracts line items from invoices"
endpoint_url = "http://invoice-svc.internal:8000/a2a"
card_url = "http://invoice-svc.internal:8000/.well-known/agent-card.json"
tags = ["finance"]
policy = "default"
```

Under `SYNAPSE_GUARDRAILS=required`, any explicit `policy` must exist in `guardrails.toml` or the
gateway refuses to start; an invalid agent `id` in `a2a.toml` also stops startup. At startup the
gateway fetches each agent's card from `card_url`, with a 15-second timeout. Connection errors,
`5xx` and `429` responses are retried twice with backoff. An agent whose `card_url` is
unreachable or invalid is logged and skipped, and the gateway starts without it; a duplicate `id`
is also logged and skipped. The registry and its endpoints are described in
[A2A agent registry](./http-api.md#a2a-agent-registry).

## `mcp.toml` {#mcptoml}

Upstream Streamable HTTP MCP tool servers to register in the gateway's MCP registry at startup.
See [MCP registration](../synapse-family/mcp/registration.md). Each server is an `[[mcp_servers]]`
table:

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `name` | string | Yes | — | Unique server identifier used in `/mcp/{name}` (`1..=128` ASCII `[A-Za-z0-9._-]` bytes, not `.` or `..`). |
| `url` | string | Yes | — | Upstream Streamable HTTP MCP endpoint (`http://` or `https://` with non-empty host; no userinfo, fragment, whitespace, control characters, or backslashes). |
| `ttl_seconds` | integer | No | no expiry | Seconds after startup when the server registration expires. |
| `policy` | string | No | the `default` policy | Guardrail policy name from `guardrails.toml` applied on `/mcp/{name}` (`GuardLane::Mcp`). |
| `headers` | table | No | `{}` | Outbound HTTP headers injected on upstream MCP connections, supporting `${ENV_VAR}` credential expansion (`$${LITERAL}` for literal `${...}`). |

Under `SYNAPSE_GUARDRAILS=required`, any explicit `policy` must exist in `guardrails.toml` or the
gateway refuses to start. Invalid `name`, `url`, or `headers` values, duplicate `name` entries, or
unset/empty `${ENV_VAR}` references in `headers` also stop startup immediately. See
[MCP tool gateway](./http-api.md#mcp-tool-gateway).

## `access_policy.toml` {#access_policytoml}

Declarative least-privilege, default-deny RBAC rules governing MCP servers/tools and A2A peer
agents (`Deny > Allow > Default-Deny` when enforcing). Uses `deny_unknown_fields`, so unknown keys
stop startup. See [Access policy (RBAC)](../configuration/access-policy.md).

### `[[rules]]` {#rules}

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `name` | string | No | — | Human-readable rule label used in validation error messages. |
| `effect` | string | No | `"allow"` | `"allow"` or `"deny"`. Matching `"deny"` rules always override `"allow"` rules. |
| `agents` | array of strings | No | any caller | Non-empty list of `"*"`, `"spiffe://<trust-domain>"`, or trust-domain-safe `"spiffe://<trust-domain>/<path-glob>"` patterns matched against verified `ctx.agent_id`. Omit to match any caller (`[]` is rejected). |
| `tenants` | array of strings | No | any tenant | Non-empty list of wildcard globs (`*`) matched against the resolved tenant. Omit to match any tenant (`[]` is rejected). |
| `users` | array of strings | No | any user | Non-empty list of wildcard globs (`*`) matched against `ctx.user`. Omit to match any user (`[]` is rejected). |
| `scopes` | array of strings | No | any scopes | Non-empty list of wildcard globs (`*`) matched against verified OAuth 2.0 `ctx.scopes`. Omit to match regardless of scopes (`[]` is rejected). |
| `mcp` | array of target tables | At least one of `mcp` or `a2a_agents` | `[]` | `{ server = "<glob>", tools = ["<glob>", ...] }` targets (both `server` and `tools` required and non-empty). |
| `a2a_agents` | array of strings | At least one of `mcp` or `a2a_agents` | `[]` | Non-empty agent-ID wildcard globs (`*`). |

```toml title="config/access_policy.toml"
[[rules]]
name = "finance-read-erp"
effect = "allow"
agents = ["spiffe://prod.acme.internal/ns/finance/sa/*"]
tenants = ["acme"]
scopes = ["mcp:erp:read"]
mcp = [{ server = "erp", tools = ["get_*", "list_*"] }]
a2a_agents = ["invoice-agent"]

[[rules]]
name = "deny-destructive-tools"
effect = "deny"
mcp = [{ server = "*", tools = ["delete_*", "drop_*"] }]
```

## `extensions.toml` {#extensionstoml}

External synchronous policy callouts (`webhook` JSON v1.0 and Envoy HTTP `ext_authz`) evaluated
across Model, MCP, and A2A surfaces. Uses `deny_unknown_fields`, so unknown keys stop startup. See
[Service extensions](../configuration/service-extensions.md).

### `[[extensions]]` {#extensions}

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `name` | string | Yes | — | Unique extension identifier (`1..=128` ASCII `[A-Za-z0-9._-]` bytes, not `.` or `..`). |
| `mode` | string | No | `"webhook"` | `"webhook"` or `"envoy_http"`. |
| `url` | string | Yes | — | `http://` or `https://` callout URL (non-empty host, no userinfo/fragment; redirects disabled). |
| `surfaces` | array of strings | Yes | — | Non-empty subset of `["model", "mcp", "a2a"]`. |
| `timeout_ms` | integer | No | `1000` | Per-callout timeout in milliseconds (`1..=60000`). |
| `on_error` | string | No | `"deny"` | `"deny"` (`503` `extension_unavailable` / JSON-RPC `-32002`) or `"allow"` (proceed + warn). |
| `allow_context_override` | boolean | No | `false` | Permits overriding `tenant`, `workspace`, and `user` on `RequestCtx` (`agent_id` and `scopes` are never overridden). |
| `forward_headers` | array of strings | No | `[]` | Allowlisted inbound request headers forwarded to the extension (rejects `authorization`, `proxy-authorization`, `dpop`, `cookie`, `set-cookie`, and hop-by-hop headers). |
| `headers` | table | No | `{}` | Static outbound HTTP headers with `${ENV_VAR}` expansion (`$${LITERAL}` escape; redacted in `Debug`; rejects reserved `x-synapse-*`, `x-forwarded-*`, and `x-request-id` headers). |

```toml title="config/extensions.toml"
[[extensions]]
name = "opa-agent-policy"
mode = "webhook"
url = "https://opa.internal/v1/synapse"
surfaces = ["model", "mcp", "a2a"]
timeout_ms = 1000
on_error = "deny"
allow_context_override = false
headers = { Authorization = "Bearer ${OPA_TOKEN}" }
```

## `quotas.toml` {#quotastoml}

Declarative rate limits, active concurrency caps, and rolling USD spend quotas across Model, MCP,
and A2A surfaces. Uses `deny_unknown_fields`, so unknown keys stop startup. See
[Quotas and rate limiting](../configuration/quotas-and-rate-limiting.md).

### `[[quotas]]` {#quotas}

Every rule must set at least one limit (`requests_per_minute`, `max_concurrent`,
`tokens_per_minute`, `hourly_usd`, `daily_usd`, or `monthly_usd`).

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `name` | string | Yes | — | Unique rule identifier across `quotas.toml` and `SynapseQuotaPolicy` CRDs (`1..=128` ASCII `[A-Za-z0-9._-]` bytes, not `.` or `..`). |
| `scope_by` | string | No | `"tenant"` | `"tenant"`, `"agent"`, `"user"`, or `"global"` (camelCase alias `scopeBy`). |
| `surfaces` | array of strings | No | `["model", "mcp", "a2a"]` | Non-empty subset of `["model", "mcp", "a2a"]`. |
| `tenants` | array of strings | No | any tenant | Non-empty list of `"*"` or exact tenant IDs (`[]` is rejected). |
| `agents` | array of strings | No | any caller | Non-empty list of `"*"`, `"spiffe://<trust-domain>"`, or trust-domain-safe `"spiffe://<trust-domain>/<path-glob>"` patterns matched against verified `ctx.agent_id` (`[]` is rejected). |
| `users` | array of strings | No | any user | Non-empty list of `"*"` or exact user IDs (`[]` is rejected). |
| `routes` | array of strings | No | any route (unless another target filter is set) | Non-empty list of `"*"`, exact route/model names, or `"<prefix>*"` globs on `surface = "model"` (`[]` is rejected). |
| `mcp_servers` | array of strings | No | any server (unless another target filter is set) | Non-empty list of `"*"`, exact server names, or `"<prefix>*"` globs on `surface = "mcp"` (camelCase alias `mcpServers`; `[]` is rejected). |
| `a2a_agents` | array of strings | No | any agent (unless another target filter is set) | Non-empty list of `"*"`, exact agent IDs, or `"<prefix>*"` globs on `surface = "a2a"` (camelCase alias `a2aAgents`; `[]` is rejected). |
| `requests_per_minute` | integer | No | — | Sustained request refill rate per minute (`>= 1`; alias `requestsPerMinute`). |
| `burst_requests` | integer | No | `requests_per_minute` | Token-bucket request burst ceiling (`>= 1`, requires `requests_per_minute`; alias `burstRequests`). |
| `max_concurrent` | integer | No | — | Maximum concurrent in-flight requests or streams (`>= 1`; alias `maxConcurrent`). |
| `tokens_per_minute` | integer | No | — | Sustained token refill rate per minute on `surface = "model"` (`>= 1`; alias `tokensPerMinute`). |
| `burst_tokens` | integer | No | `tokens_per_minute` | Token-bucket token burst ceiling (`>= 1`, requires `tokens_per_minute`; alias `burstTokens`). |
| `hourly_usd` | float | No | — | Rolling 1-hour USD spend ceiling (`> 0.0`, finite; alias `hourlyUsd`). |
| `daily_usd` | float | No | — | Rolling 24-hour USD spend ceiling (`> 0.0`, finite; alias `dailyUsd`). |
| `monthly_usd` | float | No | — | Rolling 30-day USD spend ceiling (`> 0.0`, finite; alias `monthlyUsd`). |

```toml title="config/quotas.toml"
[[quotas]]
name = "tenant-standard"
scope_by = "tenant"
surfaces = ["model", "mcp", "a2a"]
tenants = ["*"]
requests_per_minute = 120
burst_requests = 150
max_concurrent = 16
tokens_per_minute = 200000
burst_tokens = 250000
hourly_usd = 10.0
daily_usd = 100.0
monthly_usd = 1500.0
```
