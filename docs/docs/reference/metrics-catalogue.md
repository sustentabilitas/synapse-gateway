---
sidebar_position: 3
title: Metrics catalogue
description: Every metric the gateway, synapse-proxy and synapse-mcp record, with its type, unit and labels.
---

This page lists every OpenTelemetry instrument in the workspace, with the name it has in
Prometheus. For how the gateway exports metrics, what the request metrics count and which
queries and alerts to start with, see [Metrics](../operating/metrics.md).

None of the instruments declare a unit in code. Durations are recorded in seconds, which the
`_seconds` suffix shows; counters count events or tokens.

## Gateway

The gateway serves these on its metrics port, `SYNAPSE_METRICS_ADDR` (default `0.0.0.0:9090`),
and pushes them over OTLP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. The Prometheus names are
exactly as listed. Histograms have the buckets 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1,
2.5, 5, 10, 30, 60 and 120 seconds; slower requests land only in the `+Inf` bucket.

### Chat requests

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_requests_total` | Counter | requests | `route`, `model`, `system`, `lane` |
| `synapse_request_duration_seconds` | Histogram | seconds | `route`, `model`, `system`, `lane` |
| `synapse_input_tokens_total` | Counter | tokens | `route`, `model`, `system`, `lane` |
| `synapse_output_tokens_total` | Counter | tokens | `route`, `model`, `system`, `lane` |

- `route` is the route alias and `model` is the model of the leg that served the request.
- `system` is the serving leg's provider family: `vertexai` for `vertex`, `openai`, `dashscope`
  for `qwen`, and `oai_compat` for `oai_compat` and `typesafe`.
- `lane` is `standard`, `native` or `jev`. A streamed Jev answer is labelled `standard`.

Only requests that produced a response are counted; see
[What the request metrics count](../operating/metrics.md#what-the-request-metrics-count).

### Embeddings

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_embeddings_total` | Counter | requests | `route`, `model`, `provider` |
| `synapse_embedding_duration_seconds` | Histogram | seconds | `route`, `model`, `provider` |

`route` is the embedding alias; `model` and `provider` name the leg that served it. Only
successful requests are counted, and the duration covers the serving leg alone. See
[Embeddings](../guides/embeddings.md#metrics).

### Passthrough

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_passthrough_total` | Counter | calls | `provider`, `model`, `action`, `status` |
| `synapse_passthrough_fallback_total` | Counter | fallbacks | `from_model`, `to_model` |

- `synapse_passthrough_total` counts each attempt of the Gemini and Jev passthroughs.
  `provider` is `vertex` or `typesafe`; `action` is the Gemini action, or `systemone`; `status`
  is `ok` for a `2xx` response and `error` otherwise.
- `synapse_passthrough_fallback_total` counts each move to the next `vertex` leg in a Gemini
  passthrough.

### Jev

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_routing_decisions_total` | Counter | requests | `route`, `tier`, `outcome` |
| `synapse_routing_decision_duration_seconds` | Histogram | seconds | `route` |
| `synapse_jev_extraction_total` | Counter | responses | `route`, `degraded` |

- `synapse_routing_decisions_total` counts requests to `strategy = "jev"` routes. `tier` is the
  tier the decision selected; `outcome` is `decided`, `low_confidence`, `timeout`, `error` or
  `static_override`. See [Jev router](../guides/jev-router.md#metrics-and-logs).
- `synapse_routing_decision_duration_seconds` times the call to Jev, so requests with
  `"routing_strategy": "static"` don't record it.
- `synapse_jev_extraction_total` counts hybrid extraction responses; `degraded` is `true` or
  `false`. See [Jev lane](../guides/jev-lane.md#ledger-and-metrics).

### A2A

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_a2a_requests_total` | Counter | requests | `agent`, `method`, `mode`, `outcome` |
| `synapse_a2a_request_duration_seconds` | Histogram | seconds | `agent`, `method` |

- `agent` is the registered A2A agent `id`, and `method` is the JSON-RPC 2.0 `method` (for
  example `message/send`, `message/stream`, or `tasks/get`).
- `mode` is `unary` for buffered JSON responses and `stream` for `text/event-stream` SSE
  responses (or pre-upstream failures on streaming requests).
- `outcome` is `ok`, `denied` (rejected by [`access_policy.toml`](../configuration/access-policy.md)
  or [`extensions.toml`](../configuration/service-extensions.md)), `rate_limited` (rejected by
  [`quotas.toml`](../configuration/quotas-and-rate-limiting.md) or `SynapseQuotaPolicy`),
  `rpc_error` (upstream returned a JSON-RPC `error` object), `blocked` (rejected by input or
  output guardrails, unavailable classifier / Model Armor, or unavailable service extension), or `upstream_error` (transport failure, oversized
  payload/frame, or upstream non-`2xx` HTTP status). For SSE streams, both metrics are recorded
  once when the stream finishes, blocks, or disconnects.

See [Discovery and proxy](../synapse-family/a2a/discovery.md#post-a2aagentsid).

### MCP {#mcp}

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_mcp_requests_total` | Counter | requests | `server`, `tool`, `outcome` |
| `synapse_mcp_request_duration_seconds` | Histogram | seconds | `server`, `tool` |

- `server` is the MCP server name from `/mcp/{server}`, and `tool` is the MCP tool name on
  `tools/call` or `"_list"` on `tools/list`.
- `outcome` is `ok`, `denied` (rejected by `access_policy.toml` or `extensions.toml`), `rate_limited`
  (rejected by `quotas.toml` or `SynapseQuotaPolicy`), `blocked` (rejected by input or
  output guardrails, or unavailable classifier / Model Armor), `rpc_error` (upstream returned an MCP `ErrorData`
  or `CallToolResult` with `is_error = true`), or `upstream_error` (transport, connection,
  timeout, or unavailable service extension failure).

See [synapse-mcp](../synapse-family/mcp/overview.md) and
[HTTP API](./http-api.md#mcp-tool-gateway).

### Access policy (RBAC) {#access-policy-rbac}

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_rbac_decisions_total` | Counter | decisions | `surface`, `effect` |

Recorded whenever [`access_policy.toml`](../configuration/access-policy.md) is enforcing
(`is_enforcing() == true`). `surface` is `mcp` or `a2a`; `effect` is `allow` or `deny`.

### Service extensions {#service-extensions}

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_extension_calls_total` | Counter | calls | `extension`, `surface`, `mode`, `outcome` |
| `synapse_extension_call_duration_seconds` | Histogram | seconds | `extension`, `surface` |

- `extension` is the `[[extensions]]` `name` from [`extensions.toml`](../configuration/service-extensions.md).
- `surface` is `model`, `mcp`, or `a2a`; `mode` is `webhook` or `envoy_http`.
- `outcome` is `allow`, `deny`, `error_allow` (failed under `on_error = "allow"`), or `error_deny`
  (failed under `on_error = "deny"`).

### Rate limiting and quotas {#rate-limiting-and-quotas}

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_quota_decisions_total` | Counter | decisions | `policy`, `surface`, `dimension`, `outcome` |
| `synapse_quota_sync_total` | Counter | syncs | `outcome` |

- `synapse_quota_decisions_total` is recorded whenever [`quotas.toml`](../configuration/quotas-and-rate-limiting.md)
  or `SynapseQuotaPolicy` is enforcing (`is_enforcing() == true`). `surface` is `model`, `mcp`, or
  `a2a`; when `outcome` is `allowed`, `policy` is `"_all"` and `dimension` is `ok`; when `outcome`
  is `rejected`, `policy` is the offending rule's `name` and `dimension` is `rpm`, `tpm`,
  `concurrent`, `hourly_usd`, `daily_usd`, or `monthly_usd`.
- `synapse_quota_sync_total` counts background Postgres `SpendSource` fleet-spend synchronization
  attempts (`SYNAPSE_QUOTA_SYNC_SECS`); `outcome` is `ok` or `error`.

### Guardrails

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_guard_scans_total` | Counter | scans | `lane`, `direction`, `policy`, `outcome` |
| `synapse_guard_matches_total` | Counter | matches | `lane`, `direction`, `policy`, `scanner`, `severity` |
| `synapse_guard_scan_duration_seconds` | Histogram | seconds | `lane`, `direction`, `policy` |
| `synapse_guard_classifier_score` | Histogram | score | `policy`, `question` |
| `synapse_model_armor_calls_total` | Counter | calls | `policy`, `direction`, `outcome` |
| `synapse_model_armor_call_duration_seconds` | Histogram | seconds | `policy`, `direction` |

`lane` is `chat`, `passthrough`, `embeddings`, `jev`, `a2a`, `mcp` or `write` (library users only), a different set of values from the
`lane` label on `synapse_requests_total` (`standard`, `native` or `jev`). `direction` is `input`,
or `output` for chat, A2A, and MCP `tools/call` responses screened by `output_scanners` or `[guardrails.<name>.model_armor]`, with one scan per response (or SSE stream). `outcome` on `synapse_guard_scans_total` is
`pass`, `flag`, `masked`, `block`, `observe`, `classifier_error` or `model_armor_error`; `severity` is `block`, `warn` or `info`.
`question` is a classifier question name. On `synapse_model_armor_calls_total`, `outcome` is `pass`, `match`, `masked` or `error`. See
[Guardrails policy](../configuration/guardrails-policy.md#metrics).

### Configuration hot-reload {#configuration-hot-reload}

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_config_reloads_total` | Counter | reloads | `trigger`, `outcome` |
| `synapse_config_revision` | Gauge | revision | none |
| `synapse_config_last_reload_timestamp_seconds` | Gauge | seconds | none |

- `synapse_config_reloads_total` counts configuration loads and hot-reload attempts. `trigger` is
  `startup`, `http` (`POST /internal/reload`), `watch` (`SYNAPSE_CONFIG_WATCH`), `sighup`
  (`SIGHUP`), or `k8s` (`SYNAPSE_K8S_WATCH`); `outcome` is `ok` or `error`.
- `synapse_config_revision` reports the active `GatewaySnapshot` revision (`1` after startup,
  incremented on every `outcome="ok"` reload; unchanged on failed reloads).
- `synapse_config_last_reload_timestamp_seconds` reports the Unix timestamp (seconds) of the last
  successful startup load or hot-reload.

See [Kubernetes and hot-reload](../deployment/kubernetes-and-hot-reload.md).

### Cost ledger

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_ledger_dropped_total` | Counter | rows | none |
| `synapse_ledger_errors_total` | Counter | failed writes | `backend` |

- `synapse_ledger_dropped_total` counts rows dropped because the ledger queue was full.
- `synapse_ledger_errors_total` counts rows a sink failed to write. With one sink, `backend` is
  `writer`. With several, it is the failing sink's name: `sqlite`, `postgres`, `pubsub` or
  `sns`.

See [Delivery](../guides/cost-ledger.md#delivery).

### Resilience

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_resilience_calls_total` | Counter | calls | `label`, `outcome` |
| `synapse_resilience_call_duration_seconds` | Histogram | seconds | `label`, `outcome` |
| `synapse_resilience_retry_attempts_total` | Counter | retries | `label` |
| `synapse_resilience_breaker_transitions_total` | Counter | transitions | `name`, `transition` |
| `synapse_resilience_breaker_state` | Gauge | state | `name`: 0 closed, 1 open, 2 half-open |

:::note
These instruments are defined, but the current gateway never records them: chat requests have
no retries or circuit breakers. They don't appear in the exposition.
:::

## synapse-proxy

The `synapse-proxy` binary serves these on its `metrics_addr` (default `0.0.0.0:9090`) at
`GET /metrics`, in Prometheus format only. An application that embeds the proxy library can add
an OTLP exporter with `Metrics::with_otlp`.

The proxy uses the OpenTelemetry Prometheus exporter's default settings, so its exposition
differs from the gateway's: counters get a second `_total` suffix, every series carries
`otel_scope_name="synapse-proxy"`, and a `target_info` series is present. The names below are
the ones Prometheus sees:

| Metric | Type | Unit | Labels |
|---|---|---|---|
| `synapse_proxy_requests_total_total` | Counter | requests | `route`, `method`, `status`, `outcome` |
| `synapse_proxy_request_duration_seconds` | Histogram | seconds | `route`, `method` |
| `synapse_proxy_upstream_retries_total_total` | Counter | retries | `route`, `reason` |
| `synapse_proxy_upstream_errors_total_total` | Counter | errors | `route`, `reason` |
| `synapse_proxy_transform_errors_total_total` | Counter | errors | `route`, `transform` |

- `route` is the proxy route's `name`, or `none` when no route matched. `status` is the HTTP
  status returned to the client.
- `outcome` is `forwarded`, `no_route`, `context_unbound`, `transform_rejected` or
  `upstream_error`. A request rejected for an oversized body isn't counted.
- The duration runs until the response headers are ready, not until a streamed body ends.
- `synapse_proxy_upstream_retries_total_total` counts retried sends; `reason` is `connect` or
  `send`.
- `synapse_proxy_upstream_errors_total_total` counts sends that failed after every retry;
  `reason` is always `send`.
- `synapse_proxy_transform_errors_total_total` counts rejections by a request or response
  transform; `transform` is `request` or `response`.

:::warning Histogram buckets
`synapse_proxy_request_duration_seconds` uses OpenTelemetry's default buckets, which are sized
for milliseconds (0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000, 7500 and 10000),
while the values are in seconds. Every request faster than 5 seconds falls between the `le="0"`
and `le="5"` boundaries, so quantiles computed from it are meaningless below 5 seconds. Use
`_sum / _count` for average latency.
:::

## synapse-mcp

`synapse-mcp` records its instruments on a meter that the embedding application supplies; the
crate doesn't export anything itself.

| Instrument | Type | Unit | Labels |
|---|---|---|---|
| `broker_mcp_requests_total` | Counter | tool calls | `tool`, `upstream`, `outcome` |
| `broker_mcp_request_duration_seconds` | Histogram | seconds | `tool`, `upstream` |
| `broker_identity_injection_failures_total` | Counter | failures | `reason` |

- `tool` is the MCP tool name and `upstream` is the MCP server the call was routed to.
  `outcome` is `ok` or `error`.
- `broker_identity_injection_failures_total` counts calls refused because a required context
  key was missing; `reason` is always `missing_context_key`.

These are instrument names. When the meter comes from `synapse-proxy`'s `Metrics::meter()`, the
proxy's exporter settings apply: the counters appear as `broker_mcp_requests_total_total` and
`broker_identity_injection_failures_total_total`, the series carry
`otel_scope_name="sandbox-broker"`, and the histogram has the same millisecond-sized default
buckets as the proxy's.
