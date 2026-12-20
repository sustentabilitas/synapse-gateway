---
sidebar_position: 5
title: Tracing
description: Export OpenTelemetry distributed traces over OTLP/HTTP, propagate W3C traceparent and tracestate end-to-end across synapse-proxy and synapse-gateway, and correlate logs with trace IDs.
---

Both `synapse-gateway` and `synapse-proxy` emit OpenTelemetry distributed trace spans, propagate
[W3C Trace Context](https://www.w3.org/TR/trace-context/) (`traceparent` and `tracestate`) across
inbound and outbound HTTP boundaries, stamp `x-trace-id` on responses, and attach `trace_id` and
`span_id` to every structured log line.

Prompts, completions, request/response bodies, query strings, and credentials are never recorded
as span attributes or events.

## Enabling OTLP trace export {#enabling-otlp-trace-export}

Set `OTEL_EXPORTER_OTLP_ENDPOINT` (or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`) to push OpenTelemetry
protobuf spans over HTTP (`application/x-protobuf` via `BatchSpanProcessor`) to an OpenTelemetry
Collector, Tempo, Jaeger, Honeycomb, or Google Cloud Trace OTLP endpoint:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318
OTEL_SERVICE_NAME=synapse-gateway
OTEL_TRACES_SAMPLER=parentbased_traceidratio
OTEL_TRACES_SAMPLER_ARG=0.1
```

| Variable | Default | Description |
|---|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | — | Base `http://` or `https://` collector URL (non-empty host; no userinfo, query, or fragment). Pushes metrics to `<endpoint>/v1/metrics` and traces to `<endpoint>/v1/traces`. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | — | Explicit full OTLP/HTTP traces URL (`http://` or `https://`; no userinfo, query, or fragment). Overrides `<OTEL_EXPORTER_OTLP_ENDPOINT>/v1/traces` for trace export while leaving metric export unchanged. |
| `OTEL_SERVICE_NAME` | `synapse-gateway` (`synapse-proxy` on the proxy) | `service.name` OpenTelemetry resource attribute attached to exported spans and metrics. |
| `OTEL_TRACES_SAMPLER` | `always_on` | Trace sampling strategy: `always_on`, `always_off`, `traceidratio`, `parentbased_always_on`, `parentbased_always_off`, or `parentbased_traceidratio`. Unknown values fail startup. |
| `OTEL_TRACES_SAMPLER_ARG` | `1.0` | Finite sampling probability in `0.0..=1.0` used by `traceidratio` and `parentbased_traceidratio`. Values outside `0.0..=1.0` fail startup. |

Even when neither `OTEL_EXPORTER_OTLP_ENDPOINT` nor `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is set,
both binaries install a local `SdkTracerProvider` with zero network I/O so W3C `TraceId` and
`SpanId` generation, outbound `traceparent` / `tracestate` header propagation, `x-trace-id`
response headers, and log-to-trace correlation always work out of the box.

### Sampling {#sampling}

- `always_on` (default) and `always_off` sample every or zero spans regardless of any inbound
  `traceparent` flags.
- `traceidratio` samples a deterministic fraction (`OTEL_TRACES_SAMPLER_ARG`, `0.0..=1.0`) of
  traces by `TraceId`.
- `parentbased_always_on`, `parentbased_always_off`, and `parentbased_traceidratio` honour the
  remote caller's W3C `sampled` flag (`01` vs `00`) when a valid `traceparent` arrives, and apply
  the root sampler (`always_on`, `always_off`, or `traceidratio`) only when starting a new root
  trace.

### Graceful shutdown flush {#graceful-shutdown-flush}

On `SIGTERM` or `SIGINT`, after draining in-flight HTTP/TLS connections (and flushing the cost
ledger in `synapse-gateway`), both `synapse-gateway` and `synapse-proxy` invoke
`TracerHandle::shutdown_async()` (`ProxyTracerHandle::shutdown_async()`) on a blocking worker thread
to flush any spans buffered in `BatchSpanProcessor` before the process exits.

## W3C Trace Context propagation {#w3c-trace-context-propagation}

A single trace flows end-to-end from an agent sidecar through authentication, policy callouts,
guardrails, and model or agent upstreams:

```text
caller ──► synapse-proxy (HTTP {method} {route} [Server])
             ├──► POST /oauth/token STS (oauth.token_exchange [Client])
             └──► synapse-gateway (HTTP {method} {route} [Server])
                    ├──► Service Extensions (synapse.extension [Client])
                    ├──► Guardrails: Jev classifier / Model Armor [Client]
                    └──► Model / MCP / A2A upstream [Client]
```

Inbound extraction and outbound injection follow the W3C Trace Context specification strictly:

- **Inbound `traceparent`:** accepts canonical lowercase hex (`00-<32-hex-trace-id>-<16-hex-parent-id>-<2-hex-flags>`,
  as well as future versions `01..=fe` with valid trailing fields). All-zero `trace-id` or
  `parent-id`, uppercase hex, version `ff`, duplicate `traceparent` headers, or malformed values are
  ignored without failing the request, and a fresh root trace is started instead.
- **Inbound `tracestate`:** preserved only when `traceparent` is valid. Multiple `tracestate`
  headers are joined with `,`, trimmed, and validated (`1..=512` printable ASCII bytes, no CR/LF or
  control characters); oversized or non-ASCII `tracestate` values are dropped cleanly without
  invalidating `traceparent`.
- **Outbound propagation:** every outbound HTTP hop strips any untrusted caller `traceparent` /
  `tracestate` headers and injects a canonical version-`00` `traceparent` carrying the **child
  `Client` span's `span_id`** plus the sanitized `tracestate`:
  - **`synapse-proxy`:** every upstream forwarding attempt (with a distinct child `span_id` per
    retry attempt) and RFC 8693 DPoP token exchange calls (`POST /oauth/token`).
  - **`synapse-gateway`:** `ExtensionChain` (`webhook` and `envoy_http`), Google Cloud
    `ModelArmor`, `VertexNativeProvider`, `JevNativeProvider` (router, guard classifier, Jev chat
    lane, and `/typesafe/v1/systemone`), `VertexEmbedder`, `OpenAiEmbedder`, the `genai` standard
    chat lane (`ChatOptions::extra_headers`), the Gemini passthrough, and `POST /a2a/agents/{id}`.
  - **MCP (`rmcp` worker bridge):** `/mcp/{server}` captures the inbound `TaskTraceScope` and
    re-attaches it across `rmcp`'s spawned session worker tasks so `mcp.tools/list`,
    `mcp.tools/call`, `synapse.extension`, and `synapse.guard.model_armor` spans parent cleanly
    under `HTTP POST /mcp/{server}`.

### Response correlation (`x-trace-id`) {#response-correlation}

Every traced HTTP response from `synapse-gateway` and `synapse-proxy` carries the lowercase
32-hex-character `x-trace-id` response header matching the active W3C `trace_id`, so clients and
support tools can look up the exact distributed trace and structured logs from any response.

Health and scrape endpoints (`/health` and `/metrics` on `synapse-gateway`; `/healthz`,
`/healthz/liveness`, `/healthz/readiness`, `/readyz`, and `/metrics` on `synapse-proxy`) bypass
span creation and access logging to avoid probe noise.

## Span hierarchy and attributes {#span-hierarchy-and-attributes}

Model spans follow the [OpenLLMetry](https://github.com/traceloop/openllmetry) / OpenTelemetry
`gen_ai.*` semantic conventions alongside `synapse.*` operational attributes.

### `synapse-gateway` spans {#synapse-gateway-spans}

| Span name | Kind | Emitted on | Key attributes |
|---|---|---|---|
| `HTTP {method} {route}` (`HTTP {method}` on unmatched `404` paths) | `Server` | Every non-probe HTTP request | `http.request.method`, `url.path`, `http.response.status_code`, `synapse.request_id`, and (when resolved) `synapse.tenant`, `synapse.workspace`, `synapse.agent_id` |
| `gen_ai.chat` | `Client` | `/v1/chat/completions` (buffered & SSE) and Gemini passthrough | `gen_ai.operation.name = "chat"`, `gen_ai.system` (`vertexai`, `openai`, `dashscope`, `typesafe`, `oai_compat`), `gen_ai.request.model`, `gen_ai.response.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`, `synapse.route`, `synapse.lane` (`standard`, `native`, `jev`, `passthrough`), `synapse.tenant`, `synapse.workspace` (when set), `synapse.legs_attempted`, `synapse.stream` |
| `gen_ai.embeddings` | `Client` | `POST /v1/embeddings` | `gen_ai.operation.name = "embeddings"`, `gen_ai.system`, `gen_ai.request.model`, `gen_ai.response.model`, `gen_ai.usage.input_tokens`, `synapse.route`, `synapse.tenant`, `synapse.legs_attempted` |
| `gen_ai.responses` | `Client` | UHP `POST /v1/responses` | `gen_ai.operation.name = "responses"`, `gen_ai.system`, `gen_ai.response.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`, `synapse.route`, `synapse.harness`, `synapse.tenant` |
| `synapse.extension` | `Client` | Each `extensions.toml` callout | `synapse.extension.name`, `synapse.extension.mode` (`webhook` \| `envoy_http`), `synapse.surface` (`model` \| `mcp` \| `a2a`), `synapse.extension.outcome` (`allow`, `deny`, `error_deny`, `error_allow`) |
| `synapse.guard.model_armor` | `Client` | Google Cloud Model Armor input/output screening | `synapse.policy`, `synapse.direction` (`input` \| `output`), `synapse.outcome` (`pass`, `masked`, `match`, `error`) |
| `synapse.guard.classifier` | `Client` | TypeSafe Jev guardrail classifier | `synapse.route`, `synapse.outcome` (`ok` \| `error`) |
| `synapse.router.jev` | `Client` | 1D/2D Jev route planner and `/typesafe/v1/systemone` | `synapse.route`, `synapse.outcome` (plus `synapse.tenant` on the Jev passthrough) |
| `mcp.tools/list` | `Client` | MCP `tools/list` on `/mcp/{server}` | `mcp.server`, `synapse.tenant`, `synapse.outcome` (`ok`, `denied`, `rate_limited`, `not_found`, `upstream_error`) |
| `mcp.tools/call` | `Client` | MCP `tools/call` on `/mcp/{server}` | `mcp.server`, `mcp.tool`, `synapse.tenant`, `synapse.outcome` (`ok`, `blocked`, `denied`, `rate_limited`, `not_found`, `rpc_error`, `upstream_error`) |
| `a2a.invoke` | `Client` | `POST /a2a/agents/{id}` (unary & SSE) | `a2a.agent_id`, `a2a.method`, `synapse.tenant`, `synapse.outcome` |

### `synapse-proxy` spans {#synapse-proxy-spans}

| Span name | Kind | Emitted on | Key attributes |
|---|---|---|---|
| `HTTP {method} {route}` (`HTTP {method}` when no route matches) | `Server` | Every non-probe data-plane request | `http.request.method`, `url.path`, `http.response.status_code`, `synapse.route` |
| `HTTP {method} {route}` | `Client` | Each upstream forwarding attempt (including retries) | `http.request.method`, `synapse.route`, `http.response.status_code` |
| `oauth.token_exchange` | `Client` | Cache-miss RFC 8693 DPoP token exchange (`POST /oauth/token`) | `http.request.method = "POST"`, `http.response.status_code` |

### Streaming SSE span lifecycle {#streaming-sse-span-lifecycle}

For server-sent event and streaming responses, spans are **not** closed when HTTP response headers
are sent. Instead, RAII body and stream guards hold the spans open across the entire stream:

- **`TracedResponseBody` (`synapse-gateway`) and `TracedProxyBody` (`synapse-proxy`):** keep the
  root `HTTP {method} {route}` `Server` span open until the response body stream yields EOF (`None`),
  errors, or is dropped on client disconnect, then emit the metadata-only HTTP access log with true
  end-to-end stream duration.
- **`StreamSideEffects` (Chat SSE) and `PassthroughUsageGuard` (Gemini `?alt=sse`):** keep the
  `gen_ai.chat` `Client` span open until `[DONE]` or disconnect, populating final
  `gen_ai.usage.input_tokens` and `gen_ai.usage.output_tokens` before ending the span (and parenting
  any mid-stream `synapse.guard.model_armor` output chunks under `gen_ai.chat`).
- **`A2aStreamFinalizer` (`POST /a2a/agents/{id}` SSE):** keeps `a2a.invoke` open until the upstream
  agent SSE stream completes, hits a guardrail block, or disconnects.

## Log-to-trace correlation {#log-to-trace-correlation}

Every HTTP request in `synapse-gateway` runs inside a `tracing` span named `request` carrying
`trace_id`, `span_id` (the `Server` span's ID), and `request_id` (`x-synapse-message` or generated
UUID); `synapse-proxy` runs inside `proxy_request` carrying `trace_id` and `span_id`. With
`SYNAPSE_LOG_FORMAT=json` (`SYNAPSE_PROXY_LOG_FORMAT=json`), every log event emitted while serving
a request includes those fields under `"span"`, allowing Grafana/Loki/Tempo, Datadog, or Cloud
Logging to jump straight between logs, cost-ledger rows (`request_id`), and distributed traces
(`trace_id`). See [Logging](./logging.md) for JSON and HTTP access log configuration.

## Embedded gateways {#embedded-gateways}

Library callers building an in-process `Gateway` via `Gateway::builder()` use `GatewayTracer::noop()`
by default (no SDK spans exported, while still propagating W3C headers if a `TaskTraceScope` is
installed). Pass `GatewayBuilder::tracer(tracer_handle.tracer())` from `telemetry::install_tracer`
(or `GatewayTracer::from_provider(&provider)`) to record OpenTelemetry spans in-process; direct
calls to `Gateway` methods outside Axum automatically emit root `Client` spans.
