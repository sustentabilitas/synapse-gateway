---
sidebar_position: 8
title: Quotas and rate limiting
description: Reference for quotas.toml — per-tenant, per-SPIFFE-agent, per-user, and global rate limits, concurrency guards, rolling USD spend quotas, and Postgres fleet spend synchronization across Model, MCP, and A2A surfaces.
---

`quotas.toml` configures declarative, hot-reloadable **rate limiting, active concurrency guards, and rolling USD spend budgets** across **Model**, **MCP**, and **A2A** surfaces in `synapse-gateway`. Rules can partition budgets per tenant, per cryptographically attested SPIFFE workload (`agent_id`), per end user, or globally across the gateway, and can also be managed as Kubernetes [`SynapseQuotaPolicy`](../deployment/kubernetes-and-hot-reload.md#synapsequotapolicy) (`squota`) custom resources.

The gateway loads rules from `SYNAPSE_QUOTAS_PATH` (default `config/quotas.toml`) at startup according to `SYNAPSE_QUOTAS_MODE` (default `optional`). `quotas.toml` uses `deny_unknown_fields`, so unknown keys, duplicate rule names, zero limits, or malformed SPIFFE patterns fail fast at startup (or reject a candidate hot-reload with `422 Unprocessable Entity` while keeping the active snapshot serving).

## Startup modes and environment variables {#startup-modes}

| Variable | Default | Description |
| --- | --- | --- |
| `SYNAPSE_QUOTAS_PATH` | `config/quotas.toml` | Path to the declarative `[[quotas]]` TOML file (polled automatically when `SYNAPSE_CONFIG_WATCH=true`). |
| `SYNAPSE_QUOTAS_MODE` | `optional` | Loading mode: `disabled`, `optional`, or `required`. Unknown values stop startup. |
| `SYNAPSE_QUOTA_SYNC_SECS` | `10` | Background Postgres fleet-spend sync interval in seconds (`0` disables sync; valid range `0..=3600` when the `postgres` ledger sink is active). |

`SYNAPSE_QUOTAS_MODE` controls how the gateway loads `SYNAPSE_QUOTAS_PATH` and `SynapseQuotaPolicy` CRDs:

| Mode | Neither file nor CRD present | File or CRD present | Broken symlink / directory / permission error |
| --- | --- | --- | --- |
| `disabled` | Allowed (`QuotaPolicy::noop()`) | Ignored (`QuotaPolicy::noop()`) | Allowed (file is not read) |
| `optional` *(default)* | Logs `info` and runs without rate limits or quotas | Parsed, validated, and enforced; refuses to start on syntax or validation errors | **Fails closed at startup / reload** |
| `required` | **Refuses to start / reload** | Parsed, validated, and enforced; refuses to start on syntax or validation errors | **Fails closed at startup / reload** |

## Pipeline execution order {#pipeline-execution-order}

Quota admission runs **after** inbound authentication, static RBAC, and external Service Extensions — so any `tenant` or `user` enrichment applied by an extension with `allow_context_override = true` is honored — and **before** guardrails or upstream calls:

```text
Inbound HTTP / JSON-RPC request
  │
  ▼
1. GatewayAuth (SPIFFE mTLS / RFC 9449 DPoP / OIDC JWTs)
  │   Populates verified RequestCtx (tenant, workspace, user, agent_id, scopes)
  ▼
2. AccessPolicy (`config/access_policy.toml`, on MCP and A2A surfaces)
  │   Enforces Deny > Allow > Default-Deny rules
  ▼
3. ExtensionChain (`config/extensions.toml`, per `surfaces`)
  │   Runs synchronous webhook / envoy_http callouts; enriches tenant / user
  ▼
4. QuotaTracker::acquire (`config/quotas.toml` + `SynapseQuotaPolicy`)
  │   • Atomic two-pass check across all matching rules (concurrency, USD, RPM, TPM)
  │   • Returns RAII QuotaLease (holds `in_flight` slot until completion or drop)
  ▼
5. GuardEngine (`config/guardrails.toml`: scanners → Jev classifier → Model Armor)
  │
  ▼
6. Upstream provider / MCP server / A2A agent → QuotaLease::record_usage + Cost ledger
```

## Configuration schema {#configuration-schema}

```toml title="config/quotas.toml"
# Global safety ceiling across every surface
[[quotas]]
name = "gateway-global-ceiling"
scope_by = "global"
surfaces = ["model", "mcp", "a2a"]
requests_per_minute = 3000
burst_requests = 3600
max_concurrent = 256
daily_usd = 2500.0
monthly_usd = 50000.0

# Per-tenant rate, token, concurrency, and rolling USD budget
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

# Tighter token and spend cap on frontier reasoning routes
[[quotas]]
name = "frontier-model-cap"
scope_by = "tenant"
surfaces = ["model"]
routes = ["gemini-pro*", "reasoning"]
requests_per_minute = 30
max_concurrent = 4
tokens_per_minute = 60000
daily_usd = 25.0

# Per-SPIFFE-workload tool and peer-agent call limits
[[quotas]]
name = "finance-agent-tools"
scope_by = "agent"
surfaces = ["mcp", "a2a"]
agents = ["spiffe://prod.acme.internal/ns/finance/sa/*"]
mcp_servers = ["erp*"]
a2a_agents = ["invoice-*"]
requests_per_minute = 60
burst_requests = 90
max_concurrent = 8
```

### `[[quotas]]` keys {#quotas-keys}

Every rule uses `deny_unknown_fields` (and accepts camelCase aliases such as `scopeBy`, `mcpServers`, `a2aAgents`, `requestsPerMinute`, `burstRequests`, `maxConcurrent`, `tokensPerMinute`, `burstTokens`, `hourlyUsd`, `dailyUsd`, and `monthlyUsd` for parity with Kubernetes `SynapseQuotaPolicy` manifests). Every rule must configure **at least one** limit (`requests_per_minute`, `max_concurrent`, `tokens_per_minute`, `hourly_usd`, `daily_usd`, or `monthly_usd`).

| Key | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `name` | string | Yes | — | Unique rule identifier across `quotas.toml` and `SynapseQuotaPolicy` CRDs (`1..=128` ASCII `[A-Za-z0-9._-]` bytes, not `.` or `..`). Reported in `x-synapse-quota-policy` and `synapse_quota_decisions_total`. |
| `scope_by` | string | No | `"tenant"` | Bucket partitioning key: `"tenant"`, `"agent"`, `"user"`, or `"global"`. |
| `surfaces` | array of strings | No | `["model", "mcp", "a2a"]` | Non-empty subset of `["model", "mcp", "a2a"]`. |
| `tenants` | array of strings | No | any tenant | Non-empty list of `"*"` or exact tenant IDs matched against the resolved tenant (`[]` is rejected). |
| `agents` | array of strings | No | any caller | Non-empty list of `"*"`, `"spiffe://<trust-domain>"`, or trust-domain-safe `"spiffe://<trust-domain>/<path-glob>"` patterns matched against verified `ctx.agent_id` (`[]` is rejected). |
| `users` | array of strings | No | any user | Non-empty list of `"*"` or exact user IDs matched against `ctx.user` (`[]` is rejected). |
| `routes` | array of strings | No | any route (unless another target filter is set) | Non-empty list of `"*"`, exact alias/model names, or `"<prefix>*"` globs matched on `surface = "model"` (`[]` is rejected). |
| `mcp_servers` | array of strings | No | any server (unless another target filter is set) | Non-empty list of `"*"`, exact server names, or `"<prefix>*"` globs matched on `surface = "mcp"` (`[]` is rejected). |
| `a2a_agents` | array of strings | No | any agent (unless another target filter is set) | Non-empty list of `"*"`, exact agent IDs, or `"<prefix>*"` globs matched on `surface = "a2a"` (`[]` is rejected). |
| `requests_per_minute` | integer | No | — | Sustained request refill rate per minute (`>= 1`). |
| `burst_requests` | integer | No | `requests_per_minute` | Maximum token-bucket request burst capacity (`>= 1`; requires `requests_per_minute`). |
| `max_concurrent` | integer | No | — | Maximum simultaneous in-flight requests or active streams (`>= 1`). |
| `tokens_per_minute` | integer | No | — | Sustained token refill rate per minute (`>= 1`; enforced on `surface = "model"`). |
| `burst_tokens` | integer | No | `tokens_per_minute` | Maximum token-bucket token burst capacity (`>= 1`; requires `tokens_per_minute`). |
| `hourly_usd` | float | No | — | Rolling 1-hour (`3,600s`) USD spend ceiling (`> 0.0`, finite). |
| `daily_usd` | float | No | — | Rolling 24-hour (`86,400s`) USD spend ceiling (`> 0.0`, finite). |
| `monthly_usd` | float | No | — | Rolling 30-day (`2,592,000s`) USD spend ceiling (`> 0.0`, finite). |

## Matchers and dynamic partitioning {#matchers-and-partitioning}

### Principal and target matching {#principal-and-target-matching}

- **Principal matchers (`tenants`, `agents`, `users`) combine with logical AND.** Omitting a matcher matches any caller on that attribute. Setting `agents = ["spiffe://prod.acme.internal/*"]` matches only requests carrying a verified SPIFFE `agent_id` in that trust domain; unauthenticated requests without `agent_id` do not match that rule.
- **Target matchers (`routes`, `mcp_servers`, `a2a_agents`) match per surface:**
  - `routes` matches the requested chat route alias, embedding alias, UHP harness route, or Gemini passthrough `{model}` (`Jev` `/typesafe/v1/systemone` has no route alias and matches only when `routes` is omitted or contains `"*"`).
  - `mcp_servers` matches `/mcp/{server}` (`GET /mcp/servers` catalog discovery has no single target server and matches only when `mcp_servers` is omitted or contains `"*"`).
  - `a2a_agents` matches `/a2a/agents/{id}` (`GET /.well-known/a2a-agent-catalog.json` matches only when `a2a_agents` is omitted or contains `"*"`).
  - When a rule sets one or more specific (non-`"*"`) target filters — for example `routes = ["gemini-pro*"]` while omitting `mcp_servers` — surfaces without an explicit target filter do **not** match that rule.

### Scope partitioning (`scope_by`) {#scope-partitioning}

`QuotaTracker` maintains up to `16,384` live buckets (`MAX_QUOTA_BUCKETS`, evicting the least-recently-used idle `in_flight == 0` bucket first) keyed by `(rule_name, scope_by, partition)`:

| `scope_by` | Partition key | Behavior when attribute is absent |
| --- | --- | --- |
| `"tenant"` *(default)* | Resolved tenant (`ctx.tenant`, else `SYNAPSE_DEFAULT_TENANT` / `"unattributed"`) | Always non-empty |
| `"agent"` | Verified `ctx.agent_id` (`spiffe://...` or RFC 8693 `act.sub`) | Buckets under `"_anonymous"` (when the rule's `agents` matcher is omitted or `"*"`) |
| `"user"` | `ctx.user` (verified token `sub` or `x-synapse-user`) | Buckets under `"_anonymous"` (when the rule's `users` matcher is omitted or `"*"`) |
| `"global"` | `"_global"` | Shared by every request matching the rule |

## Enforceable limits and hot-reload behavior {#limits-and-hot-reload}

### Six enforceable dimensions {#six-enforceable-dimensions}

1. **Requests per minute (`requests_per_minute` + `burst_requests`)**: continuous token bucket initialized to `burst_requests` and refilling at `requests_per_minute / 60.0` requests per second. Each admitted request consumes `1.0` token.
2. **Active concurrency (`max_concurrent`)**: RAII `QuotaLease` incremented on admission and decremented in `Drop`. For streaming responses (`POST /v1/chat/completions` SSE, Gemini/Jev passthrough SSE, UHP `/v1/responses`, and streaming `POST /a2a/agents/{id}`), the lease stays attached to the stream until the final chunk is delivered or the client disconnects, preventing leaked concurrency slots.
3. **Tokens per minute (`tokens_per_minute` + `burst_tokens`)**: continuous token bucket enforced on `surface = "model"`. Before calling an upstream provider, Synapse estimates prompt tokens from the serialized request payload (`>= 1` on chat, embeddings, UHP, and Gemini passthrough; `0` on Jev passthrough), checks that available tokens are `> 0` and `>= min(estimated_input_tokens, burst_tokens)`, and reserves `estimated_input_tokens`. When execution finishes, `QuotaLease::record_usage` reconciles the reservation against actual `input_tokens + output_tokens` (including paid guardrail classifier or Jev routing tokens accrued via `accrue_usage`). Large completions can drive the bucket balance negative so subsequent requests naturally wait for refill; if a request aborts before accruing usage, the reserved prompt tokens are refunded on drop.
4. **Rolling USD budgets (`hourly_usd`, `daily_usd`, `monthly_usd`)**: tracked in memory via three 60-slot rolling ring buffers (`1h` = 60 × `60s` slots, `24h` = 60 × `1,440s` slots, `30d` = 60 × `43,200s` slots) funded from `pricing.toml` (`cost_usd`). `Retry-After` reports the exact seconds until enough oldest slots expire to bring spend back below the ceiling (minimum `1` second).

### Multi-rule atomic evaluation {#multi-rule-evaluation}

A single request can match several rules simultaneously (for example `gateway-global-ceiling`, `tenant-standard`, and `frontier-model-cap`). `QuotaTracker::acquire` evaluates all matching rules in **two passes under one lock**:

1. **Dry-run pass**: checks `max_concurrent`, `hourly_usd`, `daily_usd`, `monthly_usd`, `requests_per_minute`, and `tokens_per_minute` across every matching rule in declaration order. If any rule is exhausted, admission fails immediately and **zero** sibling buckets are debited.
2. **Commit pass**: debits `1.0` request token and `estimated_input_tokens` and increments `in_flight` on every matched bucket.

### Zero-reset hot-reload {#zero-reset-hot-reload}

Compiled `QuotaPolicy` rules live inside `GatewaySnapshot`, while live token buckets, `in_flight` counters, and rolling USD ring buffers live in the process-lifetime `QuotaTracker` on `Gateway`. When you hot-reload `quotas.toml` or update a `SynapseQuotaPolicy` CRD (`POST /internal/reload`, `SIGHUP`, `SYNAPSE_CONFIG_WATCH=true`, or `SYNAPSE_K8S_WATCH=true`):

- Raising a `daily_usd`, `requests_per_minute`, or `max_concurrent` limit unblocks throttled callers immediately while **preserving** prior spend and active concurrency counts.
- Lowering `burst_requests` or `burst_tokens` clamps existing bucket balances to the new ceiling on the next touch without resetting consumed spend.

## Multi-replica fleet spend sync (`PostgresLedger`) {#postgres-fleet-spend-sync}

Rate limits (`requests_per_minute`, `tokens_per_minute`) and `max_concurrent` are enforced locally in memory per gateway replica (`O(1)`, zero network hops on the request path). For multi-replica deployments sharing a **Postgres cost ledger** (`SYNAPSE_LEDGER_BACKENDS=postgres`, Cargo feature `ledger-postgres`), `synapse-gateway` automatically synchronizes rolling `hourly_usd`, `daily_usd`, and `monthly_usd` totals across the entire fleet:

1. Every `SYNAPSE_QUOTA_SYNC_SECS` seconds (default `10`; set `SYNAPSE_QUOTA_SYNC_SECS=0` to disable), `spawn_quota_sync` snapshots each local `(scope, partition)` cumulative spend counter (`baseline`) and queries `PostgresLedger` (`SpendSource::fetch_window_spend`) over `usage_events` (`idx_usage_events_ts_tenant`) for the last `1h`, `24h`, and `30d` grouped globally, by `tenant`, by `agent_id`, and by `user_id`.
2. Between sync ticks, local requests continue recording spend immediately. At admission time, effective rolling spend is computed without double-counting:
   ```text
   effective_spend = max(remote_window_spend + max(current_cumulative - baseline_cumulative, 0), local_ring_spend)
   ```
3. Scope-wide rules that include `model` without specific target filters (`routes`, `mcp_servers`, `a2a_agents`) or orthogonal principal narrowing use this fleet-wide aggregate; rules narrowed to specific routes (such as `routes = ["gemini-pro*"]`) use their exact per-rule local ring buffer.

## Wire-protocol error responses {#error-responses}

When a rule rejects a request, `synapse-gateway` responds in each surface's native wire format and sets `Retry-After: <seconds>` (`>= 1`) and `x-synapse-quota-policy: <rule-name>` on HTTP responses:

| Surface | Endpoint(s) | Status & headers | Error payload |
| --- | --- | --- | --- |
| **Model (OpenAI / UHP / Jev)** | `/v1/chat/completions`, `/v1/responses`, `/v1/embeddings`, `/typesafe/v1/systemone` | `429 Too Many Requests`, `Retry-After`, `x-synapse-quota-policy` | OpenAI JSON: `error.type` and `error.code` are `"rate_limit_exceeded"` (`rpm`, `tpm`, `concurrent`) or `"insufficient_quota"` (`hourly_usd`, `daily_usd`, `monthly_usd`). |
| **Model (Gemini passthrough)** | `/v1beta\|v1\|google/models/{model}:{action}` | `429 Too Many Requests`, `Retry-After`, `x-synapse-quota-policy` | Google JSON: `error.code = 429`, `error.status = "RESOURCE_EXHAUSTED"`, with `google.rpc.ErrorInfo` `reason` (`"RATE_LIMIT_EXCEEDED"` or `"INSUFFICIENT_QUOTA"`) and `metadata` (`policy`, `dimension`, `retry_after_secs`). |
| **MCP** | `GET /mcp/servers`, `/mcp/{server}` (`tools/list`, `tools/call`) | `GET /mcp/servers`: `429`, `Retry-After`, `x-synapse-quota-policy` | `tools/list` and `tools/call`: MCP JSON-RPC error `-32004` (`"quota exceeded: ..."`). Rejected `tools/call` requests also write an `mcp_call` ledger row with `status = "rate_limited"`. |
| **A2A** | Discovery (`GET`/`HEAD`) & `POST /a2a/agents/{id}` | `429 Too Many Requests`, `Retry-After`, `x-synapse-quota-policy` | `POST /a2a/agents/{id}` returns JSON-RPC 2.0 error `-32004` (`"quota exceeded: ..."`) and writes an `a2a_call` ledger row with `status = "rate_limited"`. |

OpenAI-compatible `429` example when a rolling daily USD budget is exhausted:

```http
HTTP/1.1 429 Too Many Requests
Retry-After: 840
x-synapse-quota-policy: tenant-standard
Content-Type: application/json

{
  "error": {
    "type": "insufficient_quota",
    "message": "quota exceeded on policy 'tenant-standard': daily USD budget ($100.0000) exhausted",
    "code": "insufficient_quota"
  }
}
```

## Metrics {#metrics}

See [Metrics catalogue](../reference/metrics-catalogue.md#rate-limiting-and-quotas) for full label details:

- `synapse_quota_decisions_total{policy, surface, dimension, outcome}`: incremented on every enforcing quota check (`policy = "_all"`, `dimension = "ok"`, `outcome = "allowed"` when admitted; `policy = "<rule>"`, `dimension = "rpm" | "tpm" | "concurrent" | "hourly_usd" | "daily_usd" | "monthly_usd"`, `outcome = "rejected"` when throttled).
- `synapse_quota_sync_total{outcome}`: background Postgres `SpendSource` sync attempts (`"ok"` or `"error"`).
- `synapse_mcp_requests_total` and `synapse_a2a_requests_total` record `outcome = "rate_limited"` when MCP or A2A calls are throttled.
