---
sidebar_position: 4
title: Limitations and roadmap
description: What the gateway and its sibling crates don't do yet, and the gaps to plan around.
---

This page collects what Synapse doesn't do, so you can plan around it before you depend on it.
Each item links to the page that covers it in detail.

## Request fields {#request-fields}

The gateway accepts any OpenAI chat field but forwards only some of them, and drops the rest
without an error:

- On the **standard lane**, `max_tokens`, `tool_choice`, `top_p`, `stop`, `seed` and every
  other field not listed in [`POST /v1/chat/completions`](./http-api.md#post-v1chatcompletions)
  are dropped. A response can therefore be longer than the `max_tokens` you sent. See
  [Tool calling](../guides/streaming-and-tools.md#tool-calling) for `tool_choice`.
- On the **native Vertex lane**, only `temperature`, `max_tokens`, `tools`, `tool_choice` and
  the `vertex` block are forwarded. `response_format` is ignored (use
  `vertex.response_schema`), and `system` messages are sent as user turns. See
  [Other request fields](../guides/native-vertex.md#other-request-fields).
- Streamed chunks carry no `usage`. Token counts go to the ledger and the metrics instead.
- Chat request bodies are limited to 2 MB (`POST /a2a/agents/{id}` and `/mcp/{server}` allow up
  to 16 MiB). Send large media to Vertex AI by Cloud Storage URI.

## Resilience {#resilience}

- **Retries and circuit breakers are standard-lane only.** Each `(provider, model)` leg on the
  standard lane has its own retry policy and circuit breaker, and records
  `synapse_resilience_*` metrics and `synapse::resilience` logs. On the native Vertex, Jev and
  embedding lanes, each leg gets one attempt per request with no circuit breaker, and the next
  leg in the chain provides failover. See
  [Fallback chains](../guides/fallback-chains.md#the-order-of-legs).

## Timeouts {#timeouts}

- **The native Vertex lane has no first-chunk or idle timeout.** Only
  `SYNAPSE_REQUEST_TIMEOUT_SECS` bounds a call, and it covers the whole response, so a slow
  first token waits the full timeout before the next `vertex` leg is tried. See
  [Timeouts](../guides/native-vertex.md#timeouts).
- **Streaming on the standard lane has no idle timeout** once the first chunk has arrived.
- **`SYNAPSE_REQUEST_TIMEOUT_SECS` covers the whole response** on every model lane, so long
  generations fail mid-stream unless you raise it. See
  [Streaming and tool calling](../guides/streaming-and-tools.md#timeouts).

## Observability {#observability}

- **No metric for failed chat completions.** The chat request metrics count only requests that
  produced a response. Measure chat error rates in front of the gateway; see
  [What the request metrics count](../operating/metrics.md#what-the-request-metrics-count).
- **Prompts and bodies are never logged or recorded in spans.** Structured logs, opt-in HTTP access
  logs (`SYNAPSE_ACCESS_LOG=true`), and OpenTelemetry trace spans intentionally capture metadata,
  identifiers, routing decisions, and token counts only—never prompts, completions, request/response
  bodies, query strings, or credentials. See [Logging](../operating/logging.md) and
  [Tracing](../operating/tracing.md).
- **`synapse-proxy` exposition quirks.** The proxy's counters have a doubled `_total` suffix
  and its duration histogram has millisecond-sized buckets. See
  [synapse-proxy metrics](./metrics-catalogue.md#synapse-proxy).

## Cost ledger accuracy {#cost-ledger-accuracy}

The ledger's costs are estimates built from provider token counts and your `pricing.toml`.
Cached native Vertex input is priced at the full rate, native Vertex thinking tokens are not
counted, failed attempts and abandoned streams record no tokens, unpriced chat models cost 0,
and rows can be dropped when the queue is full. [Accuracy](../guides/cost-ledger.md#accuracy)
explains each gap.

## Operations {#operations}

- **Dynamic A2A and MCP registries are in memory, per instance.** Agents and MCP servers
  registered at runtime through `/internal/a2a/agents` or `/internal/mcp/servers` exist only on
  the instance that received the call, and are lost on restart. Declare shared fleet-wide entries
  in `a2a.toml` and `mcp.toml` or via `SynapseA2aAgent` and `SynapseMcpServer` Kubernetes CRDs
  (`SYNAPSE_K8S_WATCH=true`); see
  [Running more than one instance](../deployment/production-checklist.md#running-more-than-one-instance)
  and [Kubernetes and hot-reload](../deployment/kubernetes-and-hot-reload.md).
- **SQLite is single-node.** Several instances need a shared sink such as Postgres; see
  [Sinks](../guides/cost-ledger.md#sinks).
- **The Docker images are `linux/amd64` only.** On ARM hosts, run them under emulation with
  `--platform linux/amd64`; see [Docker](../deployment/docker.md).

## synapse-mcp {#synapse-mcp}

`synapse-gateway` serves governed multi-tenant MCP over `/mcp/{server}` and `GET /mcp/servers`,
and `synapse-mcp` also offers a standalone loopback router (`mcp_gateway_router`). Not yet
supported:

- **Tool aggregation across servers.** There is no merged tool surface; each server is reached
  at its own `/mcp/<server>` path.
- **SSE back-compat** for upstream servers that speak only the legacy HTTP+SSE transport.
- **Resources, prompts, and other MCP capabilities** beyond `tools/list` and `tools/call`.
- **Concurrent bindings in standalone `mcp_gateway_router`.** While `synapse-gateway` pools up to
  256 concurrent multi-tenant upstream sessions, standalone `synapse-mcp::mcp_gateway_router`
  uses `synapse-context`'s `ContextStore` (one active identity overlay per sandbox process).
