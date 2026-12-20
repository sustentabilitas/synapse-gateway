---
sidebar_position: 5
title: Trazas distribuidas
description: Exporta trazas distribuidas de OpenTelemetry por OTLP/HTTP, propaga traceparent y tracestate W3C de extremo a extremo entre synapse-proxy y synapse-gateway, y correlaciona los logs con IDs de traza.
---

Tanto `synapse-gateway` como `synapse-proxy` emiten spans de traza distribuida de OpenTelemetry,
propagan [W3C Trace Context](https://www.w3.org/TR/trace-context/) (`traceparent` y `tracestate`) a
través de las fronteras HTTP de entrada y de salida, estampan `x-trace-id` en las respuestas y
añaden `trace_id` y `span_id` a cada línea de log estructurada.

Los prompts, las respuestas de los modelos, los cuerpos de petición o respuesta, las query strings y
las credenciales nunca se registran como atributos ni eventos de un span.

## Activar la exportación de trazas OTLP {#enabling-otlp-trace-export}

Define `OTEL_EXPORTER_OTLP_ENDPOINT` (u `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`) para enviar spans
protobuf de OpenTelemetry sobre HTTP (`application/x-protobuf` mediante `BatchSpanProcessor`) a un
OpenTelemetry Collector, Tempo, Jaeger, Honeycomb o un endpoint OTLP de Google Cloud Trace:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318
OTEL_SERVICE_NAME=synapse-gateway
OTEL_TRACES_SAMPLER=parentbased_traceidratio
OTEL_TRACES_SAMPLER_ARG=0.1
```

| Variable | Por defecto | Descripción |
|---|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | — | URL base `http://` o `https://` del colector (host no vacío; sin userinfo, query ni fragmento). Envía métricas a `<endpoint>/v1/metrics` y trazas a `<endpoint>/v1/traces`. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | — | URL OTLP/HTTP completa explícita para trazas (`http://` o `https://`; sin userinfo, query ni fragmento). Prevalece sobre `<OTEL_EXPORTER_OTLP_ENDPOINT>/v1/traces` para las trazas sin alterar la exportación de métricas. |
| `OTEL_SERVICE_NAME` | `synapse-gateway` (`synapse-proxy` en el proxy) | Atributo de recurso `service.name` de OpenTelemetry adjunto a los spans y métricas exportados. |
| `OTEL_TRACES_SAMPLER` | `always_on` | Estrategia de muestreo de trazas: `always_on`, `always_off`, `traceidratio`, `parentbased_always_on`, `parentbased_always_off` o `parentbased_traceidratio`. Los valores desconocidos detienen el arranque. |
| `OTEL_TRACES_SAMPLER_ARG` | `1.0` | Probabilidad finita de muestreo en `0.0..=1.0` usada por `traceidratio` y `parentbased_traceidratio`. Los valores fuera de `0.0..=1.0` detienen el arranque. |

Incluso cuando no se definen ni `OTEL_EXPORTER_OTLP_ENDPOINT` ni
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, ambos binarios instalan un `SdkTracerProvider` local sin E/S
de red, de modo que la generación de `TraceId` y `SpanId` W3C, la propagación de encabezados
`traceparent` / `tracestate` de salida, el encabezado `x-trace-id` de respuesta y la correlación
entre logs y trazas funcionan siempre de serie.

### Muestreo {#sampling}

- `always_on` (por defecto) y `always_off` muestrean todos o ningún span con independencia de los
  indicadores de un `traceparent` entrante.
- `traceidratio` muestrea una fracción determinista (`OTEL_TRACES_SAMPLER_ARG`, `0.0..=1.0`) de las
  trazas según su `TraceId`.
- `parentbased_always_on`, `parentbased_always_off` y `parentbased_traceidratio` respetan el
  indicador `sampled` W3C del llamante remoto (`01` frente a `00`) cuando llega un `traceparent`
  válido, y aplican el muestreador raíz (`always_on`, `always_off` o `traceidratio`) únicamente al
  iniciar una traza raíz nueva.

### Vaciado en el apagado ordenado {#graceful-shutdown-flush}

Al recibir `SIGTERM` o `SIGINT`, tras drenar las conexiones HTTP/TLS en curso (y vaciar el registro
de costes en `synapse-gateway`), tanto `synapse-gateway` como `synapse-proxy` ejecutan
`TracerHandle::shutdown_async()` (`ProxyTracerHandle::shutdown_async()`) en un hilo bloqueante para
vaciar todos los spans almacenados en el búfer de `BatchSpanProcessor` antes de que termine el
proceso.

## Propagación de W3C Trace Context {#w3c-trace-context-propagation}

Una única traza recorre de extremo a extremo el camino desde el sidecar de un agente a través de la
autenticación, las llamadas a políticas externas, los guardrails y los upstreams de modelos o
agentes:

```text
llamante ──► synapse-proxy (HTTP {method} {route} [Server])
               ├──► POST /oauth/token STS (oauth.token_exchange [Client])
               └──► synapse-gateway (HTTP {method} {route} [Server])
                      ├──► Extensiones de Servicio (synapse.extension [Client])
                      ├──► Guardrails: clasificador Jev / Model Armor [Client]
                      └──► Upstream de Modelo / MCP / A2A [Client]
```

La extracción de entrada y la inyección de salida siguen estrictamente la especificación W3C Trace
Context:

- **`traceparent` de entrada:** acepta hexadecimal en minúsculas canónico
  (`00-<32-hex-trace-id>-<16-hex-parent-id>-<2-hex-flags>`, así como versiones futuras `01..=fe` con
  campos adicionales válidos). Un `trace-id` o `parent-id` todo a ceros, caracteres hexadecimales en
  mayúsculas, la versión `ff`, encabezados `traceparent` duplicados o valores mal formados se ignoran
  sin hacer fallar la petición y se inicia en su lugar una traza raíz nueva.
- **`tracestate` de entrada:** se conserva solo cuando `traceparent` es válido. Varios encabezados
  `tracestate` se unen con `,`, se recortan y se validan (`1..=512` bytes ASCII imprimibles, sin
  CR/LF ni caracteres de control); los valores demasiado largos o no ASCII se descartan limpiamente
  sin invalidar `traceparent`.
- **Propagación de salida:** cada salto HTTP saliente elimina cualquier `traceparent` / `tracestate`
  no confiable enviado por el cliente e inyecta un `traceparent` canónico de versión `00` con el
  **`span_id` del span hijo `Client`** más el `tracestate` saneado:
  - **`synapse-proxy`:** cada intento de envío al upstream (con un `span_id` hijo distinto en cada
    reintento) y los intercambios de tokens DPoP RFC 8693 (`POST /oauth/token`).
  - **`synapse-gateway`:** `ExtensionChain` (`webhook` y `envoy_http`), Google Cloud `ModelArmor`,
    `VertexNativeProvider`, `JevNativeProvider` (router, clasificador de guardrails, carril de chat
    Jev y `/typesafe/v1/systemone`), `VertexEmbedder`, `OpenAiEmbedder`, el carril de chat estándar
    `genai` (`ChatOptions::extra_headers`), el passthrough de Gemini y `POST /a2a/agents/{id}`.
  - **MCP (puente de workers `rmcp`):** `/mcp/{server}` captura el `TaskTraceScope` entrante y lo
    reasocia a través de las tareas worker de sesión creadas por `rmcp`, de modo que los spans
    `mcp.tools/list`, `mcp.tools/call`, `synapse.extension` y `synapse.guard.model_armor` cuelgan
    correctamente de `HTTP POST /mcp/{server}`.

### Correlación en la respuesta (`x-trace-id`) {#response-correlation}

Toda respuesta HTTP trazada de `synapse-gateway` y `synapse-proxy` incluye el encabezado de
respuesta `x-trace-id` con los 32 caracteres hexadecimales en minúsculas del `trace_id` W3C activo,
para que los clientes y las herramientas de soporte puedan localizar la traza distribuida exacta y
los logs estructurados a partir de cualquier respuesta.

Los endpoints de salud y de métricas (`/health` y `/metrics` en `synapse-gateway`; `/healthz`,
`/healthz/liveness`, `/healthz/readiness`, `/readyz` y `/metrics` en `synapse-proxy`) omiten la
creación de spans y el log de accesos para evitar ruido de sondas.

## Jerarquía de spans y atributos {#span-hierarchy-and-attributes}

Los spans de modelos siguen las convenciones semánticas `gen_ai.*` de
[OpenLLMetry](https://github.com/traceloop/openllmetry) / OpenTelemetry junto con atributos
operativos `synapse.*`.

### Spans de `synapse-gateway` {#synapse-gateway-spans}

| Nombre del span | Kind | Cuándo se emite | Atributos principales |
|---|---|---|---|
| `HTTP {method} {route}` (`HTTP {method}` en paths `404` sin coincidencia) | `Server` | Cada petición HTTP que no sea sonda | `http.request.method`, `url.path`, `http.response.status_code`, `synapse.request_id` y (cuando se resuelven) `synapse.tenant`, `synapse.workspace`, `synapse.agent_id` |
| `gen_ai.chat` | `Client` | `/v1/chat/completions` (con o sin SSE) y passthrough de Gemini | `gen_ai.operation.name = "chat"`, `gen_ai.system` (`vertexai`, `openai`, `dashscope`, `typesafe`, `oai_compat`), `gen_ai.request.model`, `gen_ai.response.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`, `synapse.route`, `synapse.lane` (`standard`, `native`, `jev`, `passthrough`), `synapse.tenant`, `synapse.workspace` (si existe), `synapse.legs_attempted`, `synapse.stream` |
| `gen_ai.embeddings` | `Client` | `POST /v1/embeddings` | `gen_ai.operation.name = "embeddings"`, `gen_ai.system`, `gen_ai.request.model`, `gen_ai.response.model`, `gen_ai.usage.input_tokens`, `synapse.route`, `synapse.tenant`, `synapse.legs_attempted` |
| `gen_ai.responses` | `Client` | UHP `POST /v1/responses` | `gen_ai.operation.name = "responses"`, `gen_ai.system`, `gen_ai.response.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`, `synapse.route`, `synapse.harness`, `synapse.tenant` |
| `synapse.extension` | `Client` | Cada llamada de `extensions.toml` | `synapse.extension.name`, `synapse.extension.mode` (`webhook` \| `envoy_http`), `synapse.surface` (`model` \| `mcp` \| `a2a`), `synapse.extension.outcome` (`allow`, `deny`, `error_deny`, `error_allow`) |
| `synapse.guard.model_armor` | `Client` | Escaneo de entrada/salida en Google Cloud Model Armor | `synapse.policy`, `synapse.direction` (`input` \| `output`), `synapse.outcome` (`pass`, `masked`, `match`, `error`) |
| `synapse.guard.classifier` | `Client` | Clasificador de guardrails TypeSafe Jev | `synapse.route`, `synapse.outcome` (`ok` \| `error`) |
| `synapse.router.jev` | `Client` | Planificador Jev 1D/2D y `/typesafe/v1/systemone` | `synapse.route`, `synapse.outcome` (más `synapse.tenant` en el passthrough de Jev) |
| `mcp.tools/list` | `Client` | MCP `tools/list` en `/mcp/{server}` | `mcp.server`, `synapse.tenant`, `synapse.outcome` (`ok`, `denied`, `rate_limited`, `not_found`, `upstream_error`) |
| `mcp.tools/call` | `Client` | MCP `tools/call` en `/mcp/{server}` | `mcp.server`, `mcp.tool`, `synapse.tenant`, `synapse.outcome` (`ok`, `blocked`, `denied`, `rate_limited`, `not_found`, `rpc_error`, `upstream_error`) |
| `a2a.invoke` | `Client` | `POST /a2a/agents/{id}` (unario y SSE) | `a2a.agent_id`, `a2a.method`, `synapse.tenant`, `synapse.outcome` |

### Spans de `synapse-proxy` {#synapse-proxy-spans}

| Nombre del span | Kind | Cuándo se emite | Atributos principales |
|---|---|---|---|
| `HTTP {method} {route}` (`HTTP {method}` cuando ninguna ruta coincide) | `Server` | Cada petición del plano de datos que no sea sonda | `http.request.method`, `url.path`, `http.response.status_code`, `synapse.route` |
| `HTTP {method} {route}` | `Client` | Cada intento de reenvío al upstream (incluidos los reintentos) | `http.request.method`, `synapse.route`, `http.response.status_code` |
| `oauth.token_exchange` | `Client` | Intercambio de token DPoP RFC 8693 por fallo de caché (`POST /oauth/token`) | `http.request.method = "POST"`, `http.response.status_code` |

### Ciclo de vida de spans en streaming SSE {#streaming-sse-span-lifecycle}

En respuestas de eventos enviados por el servidor (SSE) y en streaming, los spans **no** se cierran
cuando se envían los encabezados HTTP de la respuesta. En su lugar, guardas RAII de cuerpo y de
stream mantienen los spans abiertos durante toda la transmisión:

- **`TracedResponseBody` (`synapse-gateway`) y `TracedProxyBody` (`synapse-proxy`):** mantienen
  abierto el span raíz `Server` `HTTP {method} {route}` hasta que el flujo del cuerpo llega al final
  (`None`), produce un error o se descarta al desconectarse el cliente, y entonces emiten el log de
  acceso HTTP de solo metadatos con la duración real de extremo a extremo.
- **`StreamSideEffects` (Chat SSE) y `PassthroughUsageGuard` (Gemini `?alt=sse`):** mantienen
  abierto el span `Client` `gen_ai.chat` hasta `[DONE]` o desconexión, rellenando los recuentos
  finales de `gen_ai.usage.input_tokens` y `gen_ai.usage.output_tokens` antes de cerrarlo (y
  asociando como hijos los fragmentos intermedios de salida de `synapse.guard.model_armor`).
- **`A2aStreamFinalizer` (SSE en `POST /a2a/agents/{id}`):** mantiene abierto `a2a.invoke` hasta que
  el stream SSE del agente upstream termina, se bloquea por guardrails o se desconecta.

## Correlación entre logs y trazas {#log-to-trace-correlation}

Cada petición HTTP en `synapse-gateway` se ejecuta dentro de un span de `tracing` llamado `request`
con `trace_id`, `span_id` (el ID del span `Server`) y `request_id` (`x-synapse-message` o UUID
generado); `synapse-proxy` se ejecuta dentro de `proxy_request` con `trace_id` y `span_id`. Con
`SYNAPSE_LOG_FORMAT=json` (`SYNAPSE_PROXY_LOG_FORMAT=json`), cada evento de log emitido mientras se
sirve una petición incluye esos campos bajo `"span"`, lo que permite saltar directamente en
Grafana/Loki/Tempo, Datadog o Cloud Logging entre logs, filas del registro de costes (`request_id`)
y trazas distribuidas (`trace_id`). Consulta [Logs](./logging.md) para configurar el formato JSON y
los logs de acceso HTTP.

## Gateways embebidos {#embedded-gateways}

Quienes construyen un `Gateway` en proceso mediante `Gateway::builder()` usan `GatewayTracer::noop()`
por defecto (no exporta spans del SDK, aunque sigue propagando encabezados W3C si hay un
`TaskTraceScope` activo). Pasa `GatewayBuilder::tracer(tracer_handle.tracer())` desde
`telemetry::install_tracer` (o `GatewayTracer::from_provider(&provider)`) para registrar spans de
OpenTelemetry en proceso; las llamadas directas a métodos de `Gateway` fuera de Axum emiten
automáticamente spans `Client` raíz.
