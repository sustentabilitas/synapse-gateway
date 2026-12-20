---
sidebar_position: 1
title: HTTP API
description: Every endpoint the gateway binary serves, with its request and response formats, the x-synapse-* headers and the error codes.
---

The gateway binary serves three listeners:

- the **API**, on `SYNAPSE_ADDR` (default `0.0.0.0:8080`), with every endpoint on this page
  except metrics and the A2A/MCP admin endpoints;
- the **metrics** endpoint, on `SYNAPSE_METRICS_ADDR` (default `0.0.0.0:9090`);
- the **internal admin** endpoints, `/internal/reload`, `/internal/reload/status`,
  `/internal/a2a/*`, and `/internal/mcp/*`, on `SYNAPSE_ADMIN_ADDR` (default `127.0.0.1:8081`), or
  on the API behind `GatewayAuth` with `shared`.

Inbound authentication (`SPIFFE mTLS`, `RFC 8693 STS` + `RFC 9449 DPoP`, and `OIDC` JWTs) is
controlled by `SYNAPSE_AUTH_MODE=disabled|permissive|strict`, static MCP/A2A authorization is
controlled by [`access_policy.toml`](../configuration/access-policy.md), external policy
callouts across Model, MCP, and A2A routes are controlled by
[`extensions.toml`](../configuration/service-extensions.md), and rate limits and rolling USD spend
quotas are controlled by [`quotas.toml`](../configuration/quotas-and-rate-limiting.md); see
[Security](../operating/security.md).

## Endpoints

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/health` | Liveness check. |
| `GET` | `/v1/models` | List the chat route aliases. |
| `POST` | `/v1/chat/completions` | OpenAI-compatible chat completions, streaming or not. |
| `POST` | `/v1/embeddings` | OpenAI-compatible embeddings. |
| `POST` | `/v1beta/models/{model}:{action}` | Gemini-native passthrough to Vertex AI. |
| `POST` | `/v1/models/{model}:{action}` | Gemini-native passthrough to Vertex AI. |
| `POST` | `/google/models/{model}:{action}` | Gemini-native passthrough to Vertex AI. |
| `POST` | `/typesafe/v1/systemone` | Jev passthrough to TypeSafe System One. |
| `POST` | `/internal/a2a/agents` | Register an A2A agent (admin listener, `SYNAPSE_ADMIN_ADDR`). |
| `DELETE` | `/internal/a2a/agents/{id}` | Remove an A2A agent (admin listener, `SYNAPSE_ADMIN_ADDR`). |
| `GET` | `/.well-known/a2a-agent-catalog.json` | List the registered A2A agents (with gateway-rewritten URLs). |
| `GET` | `/a2a/agents/{id}/.well-known/agent-card.json` | One agent's A2A card (with `url` rewritten). |
| `GET` | `/a2a/agents/{id}/resolve` | One agent's gateway endpoint and card. |
| `POST` | `/a2a/agents/{id}` | Proxy an A2A JSON-RPC 2.0 or SSE request to a registered agent. |
| `POST` | `/internal/mcp/servers` | Register an upstream MCP server (admin listener, `SYNAPSE_ADMIN_ADDR`). |
| `DELETE` | `/internal/mcp/servers/{name}` | Remove an upstream MCP server (admin listener, `SYNAPSE_ADMIN_ADDR`). |
| `GET` | `/mcp/servers` | List authorized MCP servers (with gateway-rewritten `endpoint_url`s). |
| `POST` / `GET` / `DELETE` | `/mcp/{server}` | Governed MCP Streamable HTTP proxy (`tools/list`, `tools/call`, SSE notifications, session close). |
| `POST` | `/internal/reload` | Atomically hot-reload configuration files and Kubernetes CRDs (admin listener, `SYNAPSE_ADMIN_ADDR`). |
| `GET` | `/internal/reload/status` | Inspect active configuration revision, counts, and last reload error (admin listener, `SYNAPSE_ADMIN_ADDR`). |
| `GET` | `/metrics` and `/` (metrics port) | Prometheus metrics. |

Any other path returns `404` with an empty body, and a known path with the wrong method returns
`405`.

## Request headers

Every endpoint except health, models, A2A discovery/admin and metrics reads these optional attribution headers
and records them on the request's [cost ledger](../guides/cost-ledger.md) rows.
[Tenant attribution](../guides/tenant-attribution.md#attribution-headers) explains each one.

| Header | Effect |
|---|---|
| `x-synapse-tenant` | Tenant. Without it, `SYNAPSE_DEFAULT_TENANT` (default `unattributed`). May be overridden by verified token claims or a [Service Extension](../configuration/service-extensions.md#context-enrichment) with `allow_context_override = true`. |
| `x-synapse-workspace` | Workspace within the tenant (also overridable via `allow_context_override = true`). |
| `x-synapse-user` | End user (overwritten by verified token `sub` under `GatewayAuth`, and overridable via `allow_context_override = true`). |
| `x-synapse-thread` | Conversation or agent thread. |
| `x-synapse-message` | Message id. On chat completions and the passthroughs it also becomes the request id. |
| `x-synapse-user-task-type` | Your own label for the work, recorded as sent. |
| `x-synapse-ai-task-type` | Overrides the [AI task type](../guides/tenant-attribution.md#ai-task-types). |
| `traceparent` | Inbound [W3C Trace Context](https://www.w3.org/TR/trace-context/) parent header (`00-<32-hex-trace-id>-<16-hex-parent-id>-<2-hex-flags>`). Valid values link the gateway's `Server` and outbound `Client` spans to the caller's trace; missing, duplicate, or malformed values start a fresh root trace without failing the request. Read on every non-probe endpoint. See [Tracing](../operating/tracing.md). |
| `tracestate` | Optional W3C vendor trace state (`<= 512` printable ASCII bytes), preserved and forwarded alongside a valid `traceparent`. |

## Response headers

Chat completion responses carry the routing report.
[Jev router](../guides/jev-router.md#response-headers) describes when each header appears.

| Header | Values |
|---|---|
| `x-synapse-routing` | `static`, `jev` or `static-override`. Always present on chat completions. |
| `x-synapse-tier` | The tier whose leg served the request. |
| `x-synapse-tier-decided` | The tier Jev chose, when a different tier served. |
| `x-synapse-reasoning-effort` | The serving leg's effort, or `client` when the request set its own. |
| `x-synapse-routing-degraded` | `timeout`, `error`, `low_confidence` or `jev_unavailable`. |
| `x-synapse-guard` | `masked` when a guardrail policy rewrote text in the request. Present on chat completions (streaming or not), embeddings, the Gemini passthrough, the Jev passthrough, and `POST /a2a/agents/{id}`. On a non-streaming chat completion or unary `POST /a2a/agents/{id}` response, also `masked` when output scanning rewrote the reply, and `blocked` when it blocked the reply (`POST /a2a/agents/{id}` also sets `blocked` on a `400` input block). See [Actions and masking](../configuration/guardrails-policy.md#actions-and-masking) and [Output scanning](../configuration/guardrails-policy.md#output-scanning). |
| `Retry-After` | Seconds (`>= 1`) until a throttled caller can retry, stamped on every `429 Too Many Requests` response produced by [`quotas.toml`](../configuration/quotas-and-rate-limiting.md#error-responses) or `SynapseQuotaPolicy`. |
| `x-synapse-quota-policy` | Name of the quota rule that rejected the request on a `429 Too Many Requests` response. |
| `x-trace-id` | 32-character lowercase hex W3C `TraceId` of the request, stamped on every HTTP response except `/health` and `/metrics`. Matches `trace_id` in structured logs and OpenTelemetry spans; see [Tracing](../operating/tracing.md#response-correlation). |

## Errors

Gateway errors are JSON in the OpenAI shape:

```json
{
  "error": {
    "type": "model_not_found",
    "message": "unknown model alias 'chat-typo'",
    "code": "model_not_found"
  }
}
```

| Status | `code` | When |
|---|---|---|
| `400` | `invalid_request_error` | The request is invalid for its route, such as an unknown `routing_strategy`, a `jev` block on the wrong kind of route, a mismatched embedding `dimensions`, or a native Vertex `4xx` that stops the chain. Also returned by a passthrough whose provider isn't configured. |
| `400` | `native_feature_unsupported` | The request uses native Vertex features and the route has no `vertex` leg. |
| `400` | `content_blocked` | A guardrail policy blocked the request. `type` is `content_policy_violation` and a `scanners` array names the scanners (including `model_armor.<filter>`). See [Block response](../configuration/guardrails-policy.md#block-response). |
| `403` | `forbidden` | Inbound workload binding failed, or a [Service Extension](../configuration/service-extensions.md) denied the Model request (`PERMISSION_DENIED` on the Gemini passthrough). |
| `404` | `model_not_found` | The `model` is not a chat route alias (chat) or an embedding alias (embeddings). |
| `429` | `rate_limit_exceeded` | Request rate (`requests_per_minute`), token rate (`tokens_per_minute`), or active concurrency (`max_concurrent`) exceeded on a [quota rule](../configuration/quotas-and-rate-limiting.md) (`RESOURCE_EXHAUSTED` with `reason = "RATE_LIMIT_EXCEEDED"` on the Gemini passthrough). Includes `Retry-After` and `x-synapse-quota-policy`. |
| `429` | `insufficient_quota` | Rolling USD spend budget (`hourly_usd`, `daily_usd`, or `monthly_usd`) exhausted on a [quota rule](../configuration/quotas-and-rate-limiting.md) (`RESOURCE_EXHAUSTED` with `reason = "INSUFFICIENT_QUOTA"` on the Gemini passthrough). Includes `Retry-After` and `x-synapse-quota-policy`. |
| `502` | `all_legs_failed` | Every leg failed. A `failures` array lists each leg's `provider`, `model` and `message`. See [When every leg fails](../guides/fallback-chains.md#when-every-leg-fails). |
| `502` | `upstream_error` | A provider failed where no further fallback was possible, such as the last native Vertex leg or an embedding leg. |
| `503` | `guard_unavailable` | A guardrail Jev classifier or Google Cloud Model Armor check failed under `on_error = "block"` in `block` mode. See [Classifier](../configuration/guardrails-policy.md#classifier) and [Google Cloud Model Armor](../configuration/guardrails-policy.md#google-cloud-model-armor). |
| `503` | `extension_unavailable` | A [Service Extension](../configuration/service-extensions.md) timed out, failed transport, or returned an invalid response under `on_error = "deny"`. |

The `message` is human-readable and can change between versions; match on `code`. A body that
isn't valid JSON, or doesn't match the endpoint's schema, is rejected before it reaches the
gateway, with a plain-text message instead of this shape: `400` for malformed JSON, `415`
without a `Content-Type: application/json` header, and `422` for a missing or mistyped field.
Bodies larger than 2 MB are rejected with `413` (`POST /a2a/agents/{id}` and `/mcp/{server}`
instead accept up to `16 MiB` and use JSON-RPC 2.0 error envelopes for protocol and policy errors;
see [`POST /a2a/agents/{id}`](#post-a2aagentsid) and [MCP tool gateway](#mcp-tool-gateway)).

The passthrough endpoints return the provider's status and body unchanged when the provider
answers. See [Gemini passthrough](#gemini-passthrough) and [Jev passthrough](#jev-passthrough).

## `GET /health`

Returns `200` with the body `ok`. It doesn't check providers or the ledger; it only shows that
the process is serving HTTP.

## `GET /v1/models`

Lists the chat route aliases from `routes.toml`, sorted by name:

```json
{
  "object": "list",
  "data": [
    { "id": "auto", "object": "model", "owned_by": "synapse" },
    { "id": "chat", "object": "model", "owned_by": "synapse" }
  ]
}
```

Embedding aliases are not listed.

## `POST /v1/chat/completions`

An OpenAI chat completion request. `model` is a route alias; the route decides which providers
and models serve it.

| Field | Type | Description |
|---|---|---|
| `model` | string | Required. A route alias from `routes.toml`. |
| `messages` | array | Required. OpenAI messages: `role`, `content` (a string, an array of content parts, or `null` on an assistant tool-call turn), and optionally `tool_calls`, `tool_call_id` and `name`. |
| `stream` | boolean | `true` for server-sent events. See [Streaming](../guides/streaming-and-tools.md#streaming). |
| `temperature` | number | Sampling temperature. |
| `max_tokens` | integer | Output token limit. Honoured on the native Vertex lane only. |
| `response_format` | object | `{"type": "text" \| "json_object" \| "json_schema", "json_schema": {...}}`. Standard lane only; on the native Vertex lane use `vertex.response_schema`. |
| `tools` | array | OpenAI function tools. See [Tool calling](../guides/streaming-and-tools.md#tool-calling). |
| `tool_choice` | string or object | Honoured on the native Vertex lane only. |
| `routing_strategy` | string | `static` or `jev`. See [Override the decision per request](../guides/jev-router.md#override-the-decision-per-request). |
| `vertex` | object | Native Vertex features: `cached_content`, `media_uris`, `response_schema`, `thinking_config`. Selects the native Vertex lane; see [Lane detection](../overview/architecture.md#lane-detection) and the [native Vertex guide](../guides/native-vertex.md). |
| `jev` | object | Typed questions for the Jev lane: `questions`, optional `state`, optional `extract`. See the [Jev lane guide](../guides/jev-lane.md). |

The gateway accepts any other field without an error, but forwards very few of them:

- The **standard lane** sends the provider `messages`, `tools`, `temperature`,
  `response_format` and an OpenAI `reasoning_effort`. It drops `max_tokens`, `tool_choice` and
  every other field, such as `top_p`, `stop` or `seed`.
- The **native Vertex lane** sends `messages`, `tools`, `tool_choice`, `temperature`,
  `max_tokens` and the `vertex` block. See
  [Other request fields](../guides/native-vertex.md#other-request-fields).

[Limitations](./limitations-roadmap.md#request-fields) lists the gaps.

### Response

A non-streaming request returns a `chat.completion`:

```json
{
  "id": "chatcmpl-3f1c9a52-7d4e-4b8a-9c1e-2a6b0f9d8e71",
  "object": "chat.completion",
  "created": 1790620000,
  "model": "gemini-3.5-flash-lite",
  "choices": [{
    "index": 0,
    "message": { "role": "assistant", "content": "Hello!" },
    "finish_reason": "stop"
  }],
  "usage": { "prompt_tokens": 9, "completion_tokens": 3, "total_tokens": 12 }
}
```

- `id` is `chatcmpl-` followed by the request id: the `x-synapse-message` header, or a
  generated UUID.
- `model` is the model of the leg that served the request, not the route alias.
- `finish_reason` is `stop`, `length`, `tool_calls` or `content_filter`. A tool call has
  `content: null` and a `tool_calls` array. `content_filter` means output scanning blocked the
  reply, and `content` is `""`.
- A [hybrid extraction](../guides/jev-lane.md#hybrid-extraction) response adds a `jev` object
  with `answers`, `survivors` and `degraded`.

### Streaming response

With `"stream": true`, the response is `text/event-stream`. Each event is a
`chat.completion.chunk` on a `data:` line, and the stream ends with `data: [DONE]`:

```text
data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":0,"model":"gemini-3.5-flash-lite","choices":[{"index":0,"delta":{"content":"Hel"},"finish_reason":null}]}

data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":0,"model":"gemini-3.5-flash-lite","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]
```

Chunks carry no `usage` and `created` is always `0`. A failure after the first chunk arrives as
an event whose body is an error object, followed by `[DONE]`; see
[Fallback while streaming](../guides/streaming-and-tools.md#fallback-while-streaming).

When output scanning blocks a streamed reply, the stream ends with a chunk whose
`finish_reason` is `content_filter`, then an error event with `type`
`content_policy_violation`, `code` `content_blocked` and the blocking `scanners`, then
`[DONE]` (or an error event with `type` / `code` `guard_unavailable` if streamed Google Cloud
Model Armor output screening fails under `on_error = "block"`). See
[Output scanning](../configuration/guardrails-policy.md#streaming-responses) and
[Google Cloud Model Armor](../configuration/guardrails-policy.md#google-cloud-model-armor).

## `POST /v1/embeddings`

| Field | Type | Description |
|---|---|---|
| `model` | string | Required. An embedding alias from the `embeddings` table of `routes.toml`. |
| `input` | string or array of strings | Required. The texts to embed. |
| `dimensions` | integer | Optional. Must equal the alias's `dimensions`. |

The response is an OpenAI `list` of `embedding` objects, in input order, with
`usage.prompt_tokens` and `usage.total_tokens`. `model` in the response is the alias. See
[Send a request](../guides/embeddings.md#send-a-request).

## Gemini passthrough

`POST /v1beta/models/{model}:{action}`, `POST /v1/models/{model}:{action}` and
`POST /google/models/{model}:{action}` behave identically; the three prefixes match the API
versions Google's Gemini SDKs use. The body is a Gemini request, forwarded verbatim to Vertex
AI with the gateway's credentials.

- `{model}` is a route alias or a Vertex AI model name, and `{action}` is the part after the
  last colon, such as `generateContent`, `streamGenerateContent` or `countTokens`.
- `streamGenerateContent` with `?alt=sse` streams the response through.
- `generateContent` and `streamGenerateContent` write a ledger row with lane `passthrough`. On
  a `5xx`, `429` or `408` response or a connection error, they try the following `vertex` legs
  of the route that lists the model; see
  [Gemini SDK clients](../guides/native-vertex.md#gemini-sdk-clients).
- Other actions are forwarded once, without a ledger row.
- A model that no route lists is forwarded as a single attempt only with
  `SYNAPSE_PASSTHROUGH_MODELS=any`; by default it gets `404`.
- Streamed calls (`?alt=sse`) can run for up to an hour. Every other call is bounded by
  `SYNAPSE_REQUEST_TIMEOUT_SECS`.
- Vertex AI's status and body are returned unchanged. A connection error on the last attempt
  returns `502` with code `upstream_error`. If the gateway has no Vertex AI project configured,
  the endpoint returns `400`.

Every action except `countTokens` and `computeTokens` is scanned under the route's policy,
else `default`, and a model id under the policy of every route that lists it (see [What is
scanned](../configuration/guardrails-policy.md#what-is-scanned)). With
`SYNAPSE_PASSTHROUGH_MODELS=routed` (the default), a model that is neither a route alias nor a
`vertex` leg gets `404`. The gateway's own errors on this endpoint use Google's error shape.

## Jev passthrough

`POST /typesafe/v1/systemone` forwards a TypeSafe System One `{state, questions}` body verbatim
with the gateway's `TYPESAFE_API_KEY`. The body must be a JSON object; if it has no `model`,
the gateway sets `jev-latest`. TypeSafe's status and body are returned unchanged, and usage is
recorded in the ledger with lane `passthrough`. Without `TYPESAFE_API_KEY`, the endpoint
returns `400`. Requests are scanned under the `default` policy. See [Jev
passthrough](../guides/jev-lane.md#jev-passthrough).

## A2A agent registry

The gateway binary serves an in-memory registry and data-plane proxy of A2A agents, seeded at
startup from `a2a.toml` (see [Configuration keys](./configuration-keys.md#a2atoml)). Each gateway
instance has its own registry. The admin endpoints are served on `SYNAPSE_ADMIN_ADDR` (default
`127.0.0.1:8081`), not on the API port, unless it is set to `shared`. Public discovery and
`POST /a2a/agents/{id}` are served on the API port behind `GatewayAuth`.

### `POST /internal/a2a/agents`

Registers an agent. Every field except `ttl_seconds` and `policy` is required:

```json
{
  "id": "invoice-agent",
  "name": "Invoice agent",
  "description": "Extracts line items from invoices",
  "endpoint_url": "http://invoice-svc.internal:8000/a2a",
  "card_url": "http://invoice-svc.internal:8000/.well-known/agent-card.json",
  "tags": ["finance"],
  "card": { "name": "Invoice agent", "url": "http://invoice-svc.internal:8000/a2a", "skills": [] },
  "ttl_seconds": 3600,
  "policy": "default"
}
```

Returns `204`. `id` must be `1..=128` ASCII `[A-Za-z0-9._-]` characters (not `.` or `..`), or the
endpoint returns `400`. If the id is already registered, the existing entry is kept and the
request still returns `204`. With `ttl_seconds`, the agent disappears from the catalogue that many
seconds after registration. `policy` names the guardrail policy applied on
`POST /a2a/agents/{id}` (default `"default"`).

### `DELETE /internal/a2a/agents/{id}`

Removes the agent. Returns `204`, whether or not the id existed.

:::warning
The `/internal/` endpoints have no authentication. Block them at your proxy; see
[The A2A admin endpoints are open](../operating/security.md#the-a2a-admin-endpoints-are-open).
:::

### `GET /.well-known/a2a-agent-catalog.json`

Lists unexpired agents (filtered by [`access_policy.toml`](../configuration/access-policy.md) when
enforcing, gated by `surface = "a2a"` [Service Extensions](../configuration/service-extensions.md)
returning `403` on deny or `503` when unavailable, and rate-limited by
[`quotas.toml`](../configuration/quotas-and-rate-limiting.md) returning `429` with `Retry-After` and
`x-synapse-quota-policy`) with `endpoint_url` and `card_url` rewritten to
the gateway's own origin
(`SYNAPSE_PUBLIC_URL`, or derived from the validated `Host` header and TLS listener scheme):

```json
{
  "version": "1.0",
  "agents": [{
    "id": "invoice-agent",
    "name": "Invoice agent",
    "description": "Extracts line items from invoices",
    "card_url": "https://gateway.example.com/a2a/agents/invoice-agent/.well-known/agent-card.json",
    "endpoint_url": "https://gateway.example.com/a2a/agents/invoice-agent",
    "tags": ["finance"]
  }]
}
```

### `GET /a2a/agents/{id}/.well-known/agent-card.json`

Returns the agent's card with top-level `"url"` rewritten to `{gateway}/a2a/agents/{id}`, `403
Forbidden` when denied by `access_policy.toml` or a Service Extension, `429 Too Many Requests`
(`Retry-After`, `x-synapse-quota-policy`) when throttled by `quotas.toml`, `503 Service Unavailable`
when a Service Extension fails under `on_error = "deny"`, or `404` with
an empty body when unknown or expired.

### `GET /a2a/agents/{id}/resolve`

Returns `{"id", "endpoint_url", "card_url", "card"}` for the agent with `endpoint_url`,
`card_url`, and `card["url"]` rewritten to the gateway proxy URL, `403 Forbidden` when denied by
`access_policy.toml` or a Service Extension, `429 Too Many Requests` (`Retry-After`,
`x-synapse-quota-policy`) when throttled by `quotas.toml`, `503 Service Unavailable` when a Service
Extension fails under `on_error = "deny"`, or `404` with an empty body when unknown or expired.

### `POST /a2a/agents/{id}`

Proxies a single JSON-RPC 2.0 request to the agent's registered upstream `endpoint_url` (`16 MiB`
body limit, HTTP redirects disabled) and returns either a unary JSON response or a
`text/event-stream` SSE stream (`4 MiB` per-frame cap, `3600s` stream timeout).

- Strips inbound `Authorization`, `DPoP`, `Cookie`, and caller `x-synapse-*` headers, and stamps
  verified `x-request-id`, `x-synapse-tenant`, `x-synapse-workspace`, `x-synapse-user`,
  `x-synapse-agent-id`, and W3C `traceparent` / `tracestate` headers on the upstream call.
- Screens inbound and outbound `TextPart` and structured `DataPart` payloads under the agent's
  `policy` (default `"default"`, `lane="a2a"`), skipping read-only control methods (`tasks/get`,
  `tasks/cancel`, `tasks/resubscribe`, `tasks/pushNotificationConfig/{get,list,delete}`,
  `agent/authenticatedExtendedCard`) and echoed `"user"` turns in `result.history`.
- Masks matches in place (`x-synapse-guard: masked`).
- Returns JSON-RPC 2.0 error envelopes on failure:
  - `400 Bad Request` + `-32700` (`Parse error`) on malformed JSON.
  - `400 Bad Request` + `-32600` (`Invalid Request`) on an invalid `{id}` path segment or invalid
    single-request JSON-RPC 2.0 envelope (batch array, missing `"2.0"`, invalid
    `id`/`method`/`params`, or unknown top-level fields).
  - `413 Payload Too Large` + `-32600` when the request body exceeds `16 MiB`.
  - `403 Forbidden` + `-32005` when `access_policy.toml` or a `surface = "a2a"` Service Extension
    denies the caller access to `{id}`.
  - `404 Not Found` + `-32004` when the agent `id` is unknown or expired.
  - `429 Too Many Requests` (`Retry-After`, `x-synapse-quota-policy`) + `-32004` (`"quota exceeded: ..."`)
    when a `surface = "a2a"` [quota rule](../configuration/quotas-and-rate-limiting.md) rejects the
    call (records `status = "rate_limited"` on the `a2a_call` ledger row).
  - `400 Bad Request` (`x-synapse-guard: blocked`) + `-32001` on input policy block; `200 OK`
    (`x-synapse-guard: blocked`) + `-32001` on unary output block; terminal SSE `-32001` frame on
    streamed output block.
  - `503 Service Unavailable` + `-32002` when a guardrail Jev classifier or Google Cloud Model Armor
    check fails under `on_error = "block"` (or as a terminal SSE `-32002` frame on streamed output),
    or when a `surface = "a2a"` Service Extension fails under `on_error = "deny"`.
  - `502 Bad Gateway` + `-32003` when the upstream agent is unreachable, exceeds `16 MiB` (unary),
    or emits an SSE frame `> 4 MiB` (terminal `-32003` SSE frame).
- Records `synapse_a2a_*` metrics and an `a2a_call` ledger row. See
  [Discovery and proxy](../synapse-family/a2a/discovery.md#post-a2aagentsid).

## MCP tool gateway {#mcp-tool-gateway}

The gateway binary serves an in-memory registry and governed multi-tenant Streamable HTTP proxy
for MCP tool servers, seeded at startup from `mcp.toml` (`SYNAPSE_MCP_PATH`; see
[Configuration keys](./configuration-keys.md#mcptoml)). Admin routes run on `SYNAPSE_ADMIN_ADDR`
(default `127.0.0.1:8081`, or on `SYNAPSE_ADDR` behind `GatewayAuth` when `shared`). `GET
/mcp/servers` and `/mcp/{server}` run on `SYNAPSE_ADDR` behind `GatewayAuth` and
[`access_policy.toml`](../configuration/access-policy.md).

### `POST /internal/mcp/servers` {#post-internalmcpservers}

Registers or hot-swaps an upstream Streamable HTTP MCP server:

```json
{
  "name": "github",
  "url": "https://mcp.github.internal/mcp",
  "ttl_seconds": 3600,
  "policy": "strict-tools",
  "headers": {
    "Authorization": "Bearer secret-gh-token"
  }
}
```

Returns `204 No Content`, or `400 Bad Request` if `name` (`1..=128` ASCII `[A-Za-z0-9._-]`, not
`.` or `..`), `url` (`http://` or `https://`, non-empty host, no userinfo/fragment), or `headers`
(valid HTTP header names and values without CR/LF) fail validation. `ttl_seconds`, `policy`, and
`headers` are optional.

### `DELETE /internal/mcp/servers/{name}` {#delete-internalmcpserversname}

Removes the server registration. Returns `204 No Content` whether or not `name` existed.

### `GET /mcp/servers` {#get-mcpservers}

Lists unexpired MCP servers the caller is allowed to use under `access_policy.toml` (after running
any `surface = "mcp"` [Service Extensions](../configuration/service-extensions.md), which return
`403 Forbidden` on deny or `503 Service Unavailable` under `on_error = "deny"`, and `surface = "mcp"`
[quota rules](../configuration/quotas-and-rate-limiting.md), which return `429 Too Many Requests`
with `Retry-After` and `x-synapse-quota-policy`), rewriting
every `endpoint_url` to `{gateway}/mcp/{name}` (`SYNAPSE_PUBLIC_URL`, or validated `Host` + TLS
listener scheme) without exposing upstream URLs, `policy`, or outbound `headers`:

```json
{
  "version": "1.0",
  "servers": [
    {
      "name": "github",
      "endpoint_url": "https://gateway.example.com/mcp/github"
    }
  ]
}
```

### `POST` / `GET` / `DELETE /mcp/{server}` {#mcp-server}

Serves the MCP Streamable HTTP transport (`16 MiB` request body limit; `413 Payload Too Large`
above `16 MiB`, `400 Bad Request` on malformed `{server}` path segments or invalid
`Mcp-Session-Id` / `Content-Length` headers):

- **Session ownership & HTTP RBAC gate:** server-level RBAC runs before session allocation. Each
  issued `Mcp-Session-Id` is bound to `(server, tenant, workspace, user, agent_id, scopes)` in a
  1024-session LRU table; cross-principal or cross-server session reuse, or disallowed `GET` /
  `DELETE` requests, return `403 Forbidden`.
- **Outbound credentials & identity pool:** pools up to 256 concurrent upstream `rmcp` clients
  keyed by `(server, upstream_url, headers)`, combining static backend `headers` (from `mcp.toml`
  or `/internal/mcp/servers`) with verified `x-synapse-tenant`, `x-synapse-workspace`,
  `x-synapse-user`, and `x-synapse-agent-id` headers.
- **Per-tool RBAC & guardrails (`GuardLane::Mcp`):** filters `tools/list` results to authorized
  tools, gates `tools/call` with `access_policy.toml`, and screens `tools/call` `arguments` and
  `CallToolResult` (`Text`, `EmbeddedResource`, `ResourceLink`, `structured_content`) in place
  under the server's `guardrails.toml` `policy` (default `"default"`).
- **MCP JSON-RPC error codes:**
  - `-32003`: RBAC or `surface = "mcp"` Service Extension denied access (`tools/list` or `tools/call`).
  - `-32001`: input arguments or tool output blocked by `guardrails.toml` (`data.type = "content_policy_violation"`).
  - `-32002`: guardrail Jev classifier or Google Cloud Model Armor unavailable under `on_error = "block"`, or Service Extension unavailable under `on_error = "deny"`.
  - `-32004`: unknown or expired MCP server (`"Unknown or expired MCP server '<server>'"`), or quota
    exceeded on `tools/list` or `tools/call` (`"quota exceeded: ..."`; throttled `tools/call`
    requests also record `status = "rate_limited"` on the `mcp_call` ledger row).
  - `-32603`: upstream MCP server unavailable or timed out (`"upstream MCP server unavailable"`).
- Records `synapse_mcp_*` and `synapse_rbac_decisions_total` metrics and writes `mcp_call` rows to
  the [cost ledger](../guides/cost-ledger.md). See [synapse-mcp](../synapse-family/mcp/overview.md).

## Configuration hot-reload {#configuration-hot-reload}

Served on `SYNAPSE_ADMIN_ADDR` (default `127.0.0.1:8081`, or on `SYNAPSE_ADDR` behind `GatewayAuth`
when `SYNAPSE_ADMIN_ADDR=shared`). See
[Kubernetes and hot-reload](../deployment/kubernetes-and-hot-reload.md).

### `POST /internal/reload` {#post-internalreload}

Builds, cross-validates, and atomically swaps a candidate `GatewaySnapshot` (plus declarative A2A
and MCP registry reconciliations) from the configured TOML files and, when `SYNAPSE_K8S_WATCH=true`,
the cached Kubernetes CRDs.

Returns `200 OK` with a `ReloadSummary` JSON payload when the swap succeeds:

```json
{
  "status": "reloaded",
  "revision": 2,
  "loaded_at": "2026-12-17T10:30:00Z",
  "routes": 14,
  "embedding_routes": 2,
  "harnesses": 1,
  "guardrail_policies": 3,
  "access_rules": 2,
  "extensions": 1,
  "quota_rules": 4,
  "mcp_servers": 2,
  "a2a_agents": 1
}
```

If any file or CRD fails parsing, `${ENV_VAR}` expansion, provider validation, A2A card fetching, or
guardrail policy reference checks, the active snapshot and registries remain untouched and the
endpoint returns `422 Unprocessable Entity`:

```json
{
  "error": {
    "message": "parsing config/routes.toml: ...",
    "type": "invalid_config",
    "revision": 1
  }
}
```

### `GET /internal/reload/status` {#get-internalreloadstatus}

Returns `200 OK` with the active `ReloadSummary` (`status: "ok"`), including `"last_error"` when the
most recent reload attempt (from HTTP, `SIGHUP`, file watch, or Kubernetes CRD watch) failed and
was rolled back. `"last_error"` is omitted once a subsequent reload succeeds.

## Metrics

`GET /metrics` and `GET /` on the metrics port return the Prometheus text format. See
[Metrics](../operating/metrics.md) and the [metrics catalogue](./metrics-catalogue.md).
