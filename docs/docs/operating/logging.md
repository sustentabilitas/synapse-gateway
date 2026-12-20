---
sidebar_position: 2
title: Logging
description: What the Synapse gateway logs, plain-text and structured JSON formats, opt-in HTTP access logs, and how to filter with RUST_LOG.
---

Read the gateway's logs to confirm what it loaded at startup, to see why a ledger sink or
Jev routing decision failed, to inspect metadata-only HTTP access logs when opted in, and to spot
configuration problems. Prompts, completions, request/response bodies, query strings, and
credentials are never logged.

## Format

`SYNAPSE_LOG_FORMAT` controls how the gateway formats events written to standard output (`text` by
default, or `json`; unknown values stop startup).

### Plain-text format (`SYNAPSE_LOG_FORMAT=text`) {#plain-text-format}

By default, the gateway writes one line per event using the
[`tracing`](https://docs.rs/tracing) crate's plain-text format: a UTC timestamp, the level,
the target (the Rust module that logged it), any active request span context, the message and any
fields.

```text
2026-09-28T20:12:50.594884Z  INFO synapse_gateway: synapse-gateway metrics listening addr=0.0.0.0:9090 otlp=false
2026-09-28T20:12:50.771039Z  INFO synapse::ledger::connect: ledger sink connected backend="postgres"
2026-09-28T20:12:50.779484Z  INFO synapse_gateway: synapse-gateway listening addr=0.0.0.0:8080 auth_mode="disabled" tls=false
```

Plain-text lines include ANSI colour codes unless the `NO_COLOR` environment variable is set to a
non-empty value. Set `NO_COLOR=1` in containers when using `SYNAPSE_LOG_FORMAT=text`.

### JSON format (`SYNAPSE_LOG_FORMAT=json`) {#json-format}

Set `SYNAPSE_LOG_FORMAT=json` to emit one single-line structured JSON object per event (`flatten_event`
enabled, with the active `request` span attached under `"span"`):

```json
{"timestamp":"2026-12-20T09:15:02.418201Z","level":"INFO","message":"route planned","mode":"jev","route":"auto","tier":"fast","outcome":"decided","span":{"name":"request","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","request_id":"msg-corr-42"},"target":"synapse::routing"}
```

Every event logged inside an HTTP request carries `span.trace_id`, `span.span_id`, and
`span.request_id`, matching the `x-trace-id` response header, OpenTelemetry spans, and the cost
ledger's `request_id`.

## HTTP access logs {#http-access-logs}

HTTP access logging is off by default (`SYNAPSE_ACCESS_LOG=false`) so existing deployments see no
per-request log volume unless opted in. Set `SYNAPSE_ACCESS_LOG=true` (or `1`; unknown boolean
strings stop startup) to emit one metadata-only `INFO` event under target `synapse::access` when
each HTTP response finishes (for SSE and streaming responses, when the stream completes or the
client disconnects):

```json
{"timestamp":"2026-12-20T09:15:02.812904Z","level":"INFO","message":"http access","method":"POST","path":"/v1/chat/completions","status":200,"duration_ms":394,"request_id":"msg-corr-42","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","tenant":"acme","agent_id":"spiffe://prod.acme.internal/ns/ai/sa/researcher","span":{"name":"request","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","request_id":"msg-corr-42"},"target":"synapse::access"}
```

| Field | Description |
|---|---|
| `method` | HTTP request method (for example `POST`). |
| `path` | Request URL path without any `?query` string. |
| `status` | HTTP response status code. |
| `duration_ms` | End-to-end request or stream duration in milliseconds. |
| `request_id` | Request correlation ID (`x-synapse-message` when valid, else generated UUID). |
| `trace_id` | 32-character lowercase hex W3C `TraceId` (also returned in `x-trace-id`). |
| `tenant` | Resolved tenant (after token verification / Service Extension override, or `SYNAPSE_DEFAULT_TENANT`). |
| `agent_id` | Verified workload SPIFFE ID / `act.sub` when authenticated, else `""`. |

`GET /health` and `GET /metrics` are skipped so liveness probes and Prometheus scrapes never flood
the access log. Request/response bodies, prompts, completions, query strings, and headers are never
logged.

## Filter with `RUST_LOG`

`RUST_LOG` sets which events are written, using `tracing`'s
[filter syntax](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html).
The default is `info`. An invalid value also means `info`.

| Target | What logs under it |
|---|---|
| `synapse_gateway` | The binary: startup and listener messages. |
| `synapse` | The gateway library, such as `synapse::ledger::connect`, `synapse::resilience` and `synapse::routing::table`. |
| `synapse::access` | Opt-in metadata-only HTTP access logs when `SYNAPSE_ACCESS_LOG=true`. |
| `synapse::guard` | Guardrail non-pass outcomes (`block`, `observe`, `masked`, `flag`) and Jev classifier failures. |
| `synapse::routing` | Jev router decisions and route leg fallbacks. |
| `synapse_a2a` | The A2A registry seed. |
| Others | Dependencies, such as `sqlx`. |

Examples:

```bash
RUST_LOG=info                     # the default
RUST_LOG=warn,synapse=info        # only warnings from dependencies
RUST_LOG=info,sqlx=warn           # hide Postgres notices at startup
RUST_LOG=info,synapse::routing=warn   # drop the per-request "route planned" events
RUST_LOG=info,synapse::guard=warn     # only log guardrail block and observe (dry-run) events
```

With the Postgres ledger, `sqlx` logs an `info` notice for each column the gateway checks
when it creates the `usage_events` table, such as
`column "user_id" of relation "usage_events" already exists, skipping`. They are harmless;
`sqlx=warn` hides them.

## What is logged

### At startup

| Level | Message | Meaning |
|---|---|---|
| `INFO` | `synapse-gateway metrics listening` | The metrics listener is up; `otlp` says whether OTLP push is on. |
| `INFO` | `ledger sink connected` | A ledger sink connected; `backend` names it. |
| `ERROR` | `ledger sink connect failed; skipping` | A ledger sink could not connect and records nothing until the gateway restarts; `error` says why. |
| `WARN` | `no ledger sinks available; usage accounting disabled` | No sink connected. The gateway serves requests without recording usage. |
| `WARN` | `retrying pubsub ledger connect` | The Pub/Sub sink is retrying its connection. |
| `WARN` | `dropping route legs: ...` | Lenient provider validation removed a provider's legs because its credential is missing. |
| `WARN` | `lenient provider validation pruned the route table` | Summary of what lenient validation removed, with alias counts before and after. |
| `WARN` | `jev route downgraded to static ...` | A `jev` route lost its Jev router under lenient validation. |
| `WARN` | `jev route default_tier pruned; re-picked` | A `jev` route's `default_tier` lost all its legs, and another tier took its place. |
| `INFO` | `a2a seed file absent; starting with empty A2A registry` | No `a2a.toml` was found. |
| `INFO` / `WARN` | `seeded a2a agent`, `skipping a2a seed agent: card fetch failed after retries` | A2A seed results, one per agent. |
| `INFO` | `synapse-gateway listening` | The API listener is up and the gateway is ready. |

If the gateway cannot start, for example because `routes.toml` is missing or invalid or a
provider credential is unset under strict validation, it prints `Error:` and the cause to
standard error and exits with a non-zero status.

### While serving

| Level | Target | Message | Meaning |
|---|---|---|---|
| `WARN` | `synapse::guard` | `guardrail match` | A guardrail scan produced `outcome = "block"` or `outcome = "observe"` (dry-run would-block). Fields: `policy`, `lane`, `direction`, `outcome`, `scanners`. See [Guardrails policy](../configuration/guardrails-policy.md#logs-and-ledger-rows). |
| `INFO` | `synapse::guard` | `guardrail match` | A guardrail scan produced `outcome = "masked"` or `outcome = "flag"` (`action = "log"` / `warn` severity). |
| `WARN` | `synapse::guard` | `jev guard classifier failed after trying all typesafe legs` | A policy's Jev classifier gave no valid answer; `route`, `model`, `error.kind` and `http.status` say how. |
| `INFO` | `synapse::routing` | `route planned` | One per request on a `jev` route, with the mode, decided tier, outcome, effort and Jev's scores. See [Jev router](../guides/jev-router.md#metrics-and-logs). |
| `WARN` | `synapse::routing` | `jev decision timed out; routing to default_tier` | Jev did not answer within `timeout_ms`. |
| `WARN` | `synapse::routing` | `jev decision failed; routing to default_tier` | Jev failed; `error.kind` and `http.status` say how. The response body is never logged. |
| `WARN` | `synapse::routing` | `leg failed; falling back to next leg` | A route leg failed and the chain advanced to the next leg, with `route`, failing `provider`/`model`, next `provider`/`model`, and error classification. See [Fallback chains](../guides/fallback-chains.md). |
| `WARN` | `synapse::resilience` | `retrying outbound call` | A transient provider error (`5xx`, `429`, `408`, timeout/connect) is being retried on the same leg with exponential backoff (`label`, `attempt`, `next_delay_ms`, `error`). |
| `WARN` / `INFO` | `synapse::resilience` | `circuit breaker opened`, `circuit breaker half-open`, `circuit breaker closed` | A provider's circuit breaker changed state (`name`, `consecutive_failures`). |
| `WARN` | `synapse::ledger` | `ledger write failed` | The only ledger sink rejected a row, which is lost. |
| `WARN` | `synapse::ledger` | `ledger sink write failed` | One of several sinks rejected a row; `backend` names it. The other sinks still got the row. |
| `WARN` | `synapse::ledger` | `ledger background writer stopped` | The ledger writer exited; no further rows are recorded. |
| `ERROR` | `synapse_gateway` | `metrics server stopped` | The metrics listener failed. |

Ledger failure lines carry the row's `tenant`, and `ledger write failed` also its
`request_id`, so you can find the affected usage.

### Not logged

- **Per-request access lines by default.** `SYNAPSE_ACCESS_LOG` defaults to `false`, and `/health`
  and `/metrics` are never logged even when `SYNAPSE_ACCESS_LOG=true`.
- **Content and credentials.** Prompts, messages, completions, request/response bodies, query
  strings, headers (`Authorization`, `DPoP`, `Cookie`), and upstream error bodies are never logged.

## Tracing {#tracing}

The gateway emits OpenTelemetry distributed trace spans over OTLP/HTTP
(`OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`), propagates W3C `traceparent`
and `tracestate` headers end-to-end across `synapse-proxy`, Service Extensions, Model Armor, model
providers, MCP, and A2A, stamps `x-trace-id` on HTTP responses, and attaches `trace_id`, `span_id`,
and `request_id` to every request-scoped log event. See [Tracing](./tracing.md) for OTLP
configuration, sampling, the OpenLLMetry `gen_ai.*` span hierarchy, and streaming SSE span
behavior.
