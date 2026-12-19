---
sidebar_position: 3
title: Catálogo de métricas
description: Todas las métricas que registran el gateway, synapse-proxy y synapse-mcp, con su tipo, unidad y etiquetas.
---

Esta página lista todos los instrumentos de OpenTelemetry del workspace, con el nombre que tienen
en Prometheus. Para saber cómo exporta métricas el gateway, qué cuentan las métricas de
peticiones y con qué consultas y alertas empezar, consulta [Métricas](../operating/metrics.md).

Ninguno de los instrumentos declara una unidad en el código. Las duraciones se registran en
segundos, como indica el sufijo `_seconds`; los contadores cuentan eventos o tokens.

## Gateway {#gateway}

El gateway las sirve en su puerto de métricas, `SYNAPSE_METRICS_ADDR` (por defecto
`0.0.0.0:9090`), y las envía por OTLP cuando `OTEL_EXPORTER_OTLP_ENDPOINT` está definida. Los
nombres en Prometheus son exactamente los listados. Los histogramas tienen los buckets 0.005,
0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60 y 120 segundos; las peticiones más
lentas solo caen en el bucket `+Inf`.

### Peticiones de chat {#chat-requests}

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_requests_total` | Counter | peticiones | `route`, `model`, `system`, `lane` |
| `synapse_request_duration_seconds` | Histogram | segundos | `route`, `model`, `system`, `lane` |
| `synapse_input_tokens_total` | Counter | tokens | `route`, `model`, `system`, `lane` |
| `synapse_output_tokens_total` | Counter | tokens | `route`, `model`, `system`, `lane` |

- `route` es el alias de la ruta y `model` es el modelo del tramo que sirvió la petición.
- `system` es la familia de proveedor del tramo que sirvió: `vertexai` para `vertex`, `openai`,
  `dashscope` para `qwen`, y `oai_compat` para `oai_compat` y `typesafe`.
- `lane` es `standard`, `native` o `jev`. Una respuesta de Jev con streaming se etiqueta como
  `standard`.

Solo se cuentan las peticiones que produjeron una respuesta; consulta
[Qué cuentan las métricas de peticiones](../operating/metrics.md#what-the-request-metrics-count).

### Embeddings {#embeddings}

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_embeddings_total` | Counter | peticiones | `route`, `model`, `provider` |
| `synapse_embedding_duration_seconds` | Histogram | segundos | `route`, `model`, `provider` |

`route` es el alias de embeddings; `model` y `provider` indican el tramo que la sirvió. Solo se
cuentan las peticiones con éxito, y la duración cubre únicamente el tramo que sirvió. Consulta
[Embeddings](../guides/embeddings.md#metrics).

### Passthrough {#passthrough}

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_passthrough_total` | Counter | llamadas | `provider`, `model`, `action`, `status` |
| `synapse_passthrough_fallback_total` | Counter | fallbacks | `from_model`, `to_model` |

- `synapse_passthrough_total` cuenta cada intento de los passthroughs de Gemini y Jev.
  `provider` es `vertex` o `typesafe`; `action` es la acción de Gemini, o `systemone`; `status`
  es `ok` para una respuesta `2xx` y `error` en otro caso.
- `synapse_passthrough_fallback_total` cuenta cada paso al siguiente tramo `vertex` en un
  passthrough de Gemini.

### Jev {#jev}

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_routing_decisions_total` | Counter | peticiones | `route`, `tier`, `outcome` |
| `synapse_routing_decision_duration_seconds` | Histogram | segundos | `route` |
| `synapse_jev_extraction_total` | Counter | respuestas | `route`, `degraded` |

- `synapse_routing_decisions_total` cuenta las peticiones a rutas `strategy = "jev"`. `tier` es
  el nivel que seleccionó la decisión; `outcome` es `decided`, `low_confidence`, `timeout`,
  `error` o `static_override`. Consulta [Router Jev](../guides/jev-router.md#metrics-and-logs).
- `synapse_routing_decision_duration_seconds` mide la llamada a Jev, así que las peticiones con
  `"routing_strategy": "static"` no la registran.
- `synapse_jev_extraction_total` cuenta las respuestas de extracción híbrida; `degraded` es
  `true` o `false`. Consulta [Carril Jev](../guides/jev-lane.md#ledger-and-metrics).

### A2A {#a2a}

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_a2a_requests_total` | Counter | peticiones | `agent`, `method`, `mode`, `outcome` |
| `synapse_a2a_request_duration_seconds` | Histogram | segundos | `agent`, `method` |

- `agent` es el `id` del agente A2A registrado y `method` es el `method` JSON-RPC 2.0 (por ejemplo
  `message/send`, `message/stream` o `tasks/get`).
- `mode` es `unary` para respuestas JSON en búfer y `stream` para respuestas SSE
  `text/event-stream` (o fallos previos al agente en peticiones de streaming).
- `outcome` es `ok`, `denied` (rechazada por
  [`access_policy.toml`](../configuration/access-policy.md) o
  [`extensions.toml`](../configuration/service-extensions.md)), `rate_limited` (rechazada por
  [`quotas.toml`](../configuration/quotas-and-rate-limiting.md) o `SynapseQuotaPolicy`),
  `rpc_error` (el agente devolvió un objeto `error` JSON-RPC), `blocked` (rechazada por guardrails
  de entrada o salida, clasificador o Model Armor no disponible, o extensión de servicio no
  disponible) o `upstream_error` (fallo de transporte, cuerpo o trama demasiado grande o estado
  HTTP distinto de `2xx` del agente). En streams SSE, ambas métricas se registran una sola vez
  cuando el stream termina, se bloquea o se desconecta.

Consulta [Descubrimiento y proxy](../synapse-family/a2a/discovery.md#post-a2aagentsid).

### MCP {#mcp}

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_mcp_requests_total` | Counter | peticiones | `server`, `tool`, `outcome` |
| `synapse_mcp_request_duration_seconds` | Histogram | segundos | `server`, `tool` |

- `server` es el nombre del servidor MCP de `/mcp/{server}`, y `tool` es el nombre de la
  herramienta MCP en `tools/call` o `"_list"` en `tools/list`.
- `outcome` es `ok`, `denied` (rechazada por `access_policy.toml` o `extensions.toml`),
  `rate_limited` (rechazada por `quotas.toml` o `SynapseQuotaPolicy`), `blocked`
  (rechazada por guardrails de entrada o salida, o clasificador / Model Armor no disponible),
  `rpc_error` (el upstream devolvió un `ErrorData` MCP o un `CallToolResult` con `is_error = true`)
  o `upstream_error` (fallo de transporte, conexión, timeout o extensión de servicio no disponible).

Consulta [synapse-mcp](../synapse-family/mcp/overview.md) y
[API HTTP](./http-api.md#mcp-tool-gateway).

### Política de acceso (RBAC) {#access-policy-rbac}

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_rbac_decisions_total` | Counter | decisiones | `surface`, `effect` |

Se registra siempre que [`access_policy.toml`](../configuration/access-policy.md) está activa
(`is_enforcing() == true`). `surface` es `mcp` o `a2a`; `effect` es `allow` o `deny`.

### Extensiones de servicio {#service-extensions}

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_extension_calls_total` | Counter | llamadas | `extension`, `surface`, `mode`, `outcome` |
| `synapse_extension_call_duration_seconds` | Histogram | segundos | `extension`, `surface` |

- `extension` es el `name` de `[[extensions]]` en [`extensions.toml`](../configuration/service-extensions.md).
- `surface` es `model`, `mcp` o `a2a`; `mode` es `webhook` o `envoy_http`.
- `outcome` es `allow`, `deny`, `error_allow` (fallo con `on_error = "allow"`) o `error_deny`
  (fallo con `on_error = "deny"`).

### Limitación de tasa y cuotas {#rate-limiting-and-quotas}

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_quota_decisions_total` | Counter | decisiones | `policy`, `surface`, `dimension`, `outcome` |
| `synapse_quota_sync_total` | Counter | sincronizaciones | `outcome` |

- `synapse_quota_decisions_total` se registra siempre que
  [`quotas.toml`](../configuration/quotas-and-rate-limiting.md) o `SynapseQuotaPolicy` está activa
  (`is_enforcing() == true`). `surface` es `model`, `mcp` o `a2a`; cuando `outcome` es `allowed`,
  `policy` es `"_all"` y `dimension` es `ok`; cuando `outcome` es `rejected`, `policy` es el `name`
  de la regla que rechazó la petición y `dimension` es `rpm`, `tpm`, `concurrent`, `hourly_usd`,
  `daily_usd` o `monthly_usd`.
- `synapse_quota_sync_total` cuenta los intentos en segundo plano de sincronización del gasto de la
  flota con `SpendSource` en Postgres (`SYNAPSE_QUOTA_SYNC_SECS`); `outcome` es `ok` o `error`.

### Guardrails {#guardrails}

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_guard_scans_total` | Counter | escaneos | `lane`, `direction`, `policy`, `outcome` |
| `synapse_guard_matches_total` | Counter | coincidencias | `lane`, `direction`, `policy`, `scanner`, `severity` |
| `synapse_guard_scan_duration_seconds` | Histogram | segundos | `lane`, `direction`, `policy` |
| `synapse_guard_classifier_score` | Histogram | puntuación | `policy`, `question` |
| `synapse_model_armor_calls_total` | Counter | llamadas | `policy`, `direction`, `outcome` |
| `synapse_model_armor_call_duration_seconds` | Histogram | segundos | `policy`, `direction` |

`lane` es `chat`, `passthrough`, `embeddings`, `jev`, `a2a`, `mcp` o `write` (solo para quien usa la biblioteca), un conjunto de valores distinto del de
la etiqueta `lane` de `synapse_requests_total` (`standard`, `native` o `jev`). `direction` es `input`,
u `output` para las respuestas de chat, A2A y `tools/call` de MCP revisadas por `output_scanners` o `[guardrails.<name>.model_armor]`, con un escaneo por respuesta (o stream SSE). `outcome` en `synapse_guard_scans_total` es
`pass`, `flag`, `masked`, `block`, `observe`, `classifier_error` o `model_armor_error`; `severity` es `block`, `warn` o `info`.
`question` es el nombre de una pregunta del clasificador. En `synapse_model_armor_calls_total`, `outcome` es `pass`, `match`, `masked` o `error`.
Consulta [Política de guardrails](../configuration/guardrails-policy.md#metrics).

### Recarga de configuración en caliente {#configuration-hot-reload}

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_config_reloads_total` | Counter | recargas | `trigger`, `outcome` |
| `synapse_config_revision` | Gauge | revisión | ninguna |
| `synapse_config_last_reload_timestamp_seconds` | Gauge | segundos | ninguna |

- `synapse_config_reloads_total` cuenta las cargas de configuración y los intentos de recarga en
  caliente. `trigger` es `startup`, `http` (`POST /internal/reload`), `watch`
  (`SYNAPSE_CONFIG_WATCH`), `sighup` (`SIGHUP`) o `k8s` (`SYNAPSE_K8S_WATCH`); `outcome` es `ok` o
  `error`.
- `synapse_config_revision` informa de la revisión `GatewaySnapshot` activa (`1` tras el arranque,
  incrementada en cada recarga con `outcome="ok"`; no cambia si la recarga falla).
- `synapse_config_last_reload_timestamp_seconds` informa de la marca de tiempo Unix (en segundos) de
  la última carga inicial o recarga en caliente con éxito.

Consulta [Kubernetes y recarga en caliente](../deployment/kubernetes-and-hot-reload.md).

### Registro de costes {#cost-ledger}

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_ledger_dropped_total` | Counter | filas | ninguna |
| `synapse_ledger_errors_total` | Counter | escrituras fallidas | `backend` |

- `synapse_ledger_dropped_total` cuenta las filas descartadas porque la cola del registro estaba
  llena.
- `synapse_ledger_errors_total` cuenta las filas que un destino no pudo escribir. Con un solo
  destino, `backend` es `writer`. Con varios, es el nombre del destino que falla: `sqlite`,
  `postgres`, `pubsub` o `sns`.

Consulta [Entrega](../guides/cost-ledger.md#delivery).

### Resiliencia {#resilience}

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_resilience_calls_total` | Counter | llamadas | `label`, `outcome` |
| `synapse_resilience_call_duration_seconds` | Histogram | segundos | `label`, `outcome` |
| `synapse_resilience_retry_attempts_total` | Counter | reintentos | `label` |
| `synapse_resilience_breaker_transitions_total` | Counter | transiciones | `name`, `transition` |
| `synapse_resilience_breaker_state` | Gauge | estado | `name`: 0 cerrado, 1 abierto, 2 semiabierto |

:::note
Estos instrumentos están definidos, pero el gateway actual nunca los registra: las peticiones de
chat no tienen reintentos ni circuit breakers. No aparecen en la exposición.
:::

## synapse-proxy {#synapse-proxy}

El binario `synapse-proxy` las sirve en su `metrics_addr` (por defecto `0.0.0.0:9090`) en
`GET /metrics`, solo en formato Prometheus. Una aplicación que embebe la biblioteca del proxy
puede añadir un exportador OTLP con `Metrics::with_otlp`.

El proxy usa la configuración por defecto del exportador de Prometheus de OpenTelemetry, así que
su exposición difiere de la del gateway: los contadores reciben un segundo sufijo `_total`, cada
serie lleva `otel_scope_name="synapse-proxy"` y hay una serie `target_info`. Los nombres de abajo
son los que ve Prometheus:

| Métrica | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `synapse_proxy_requests_total_total` | Counter | peticiones | `route`, `method`, `status`, `outcome` |
| `synapse_proxy_request_duration_seconds` | Histogram | segundos | `route`, `method` |
| `synapse_proxy_upstream_retries_total_total` | Counter | reintentos | `route`, `reason` |
| `synapse_proxy_upstream_errors_total_total` | Counter | errores | `route`, `reason` |
| `synapse_proxy_transform_errors_total_total` | Counter | errores | `route`, `transform` |

- `route` es el `name` de la ruta del proxy, o `none` cuando no coincidió ninguna ruta. `status`
  es el estado HTTP devuelto al cliente.
- `outcome` es `forwarded`, `no_route`, `context_unbound`, `transform_rejected` o
  `upstream_error`. Una petición rechazada por un cuerpo demasiado grande no se cuenta.
- La duración corre hasta que los encabezados de la respuesta están listos, no hasta que termina
  un cuerpo transmitido en streaming.
- `synapse_proxy_upstream_retries_total_total` cuenta los envíos reintentados; `reason` es
  `connect` o `send`.
- `synapse_proxy_upstream_errors_total_total` cuenta los envíos que fallaron tras todos los
  reintentos; `reason` es siempre `send`.
- `synapse_proxy_transform_errors_total_total` cuenta los rechazos de una transformación de
  petición o de respuesta; `transform` es `request` o `response`.

:::warning Buckets del histograma
`synapse_proxy_request_duration_seconds` usa los buckets por defecto de OpenTelemetry, que están
dimensionados para milisegundos (0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000,
7500 y 10000), mientras que los valores están en segundos. Toda petición de menos de 5 segundos
cae entre los límites `le="0"` y `le="5"`, así que los cuantiles calculados a partir de este
histograma no tienen sentido por debajo de 5 segundos. Usa `_sum / _count` para la latencia
media.
:::

## synapse-mcp {#synapse-mcp}

`synapse-mcp` registra sus instrumentos en un meter que proporciona la aplicación que lo embebe;
el crate no exporta nada por sí mismo.

| Instrumento | Tipo | Unidad | Etiquetas |
|---|---|---|---|
| `broker_mcp_requests_total` | Counter | llamadas a herramientas | `tool`, `upstream`, `outcome` |
| `broker_mcp_request_duration_seconds` | Histogram | segundos | `tool`, `upstream` |
| `broker_identity_injection_failures_total` | Counter | fallos | `reason` |

- `tool` es el nombre de la herramienta MCP y `upstream` es el servidor MCP al que se enrutó la
  llamada. `outcome` es `ok` o `error`.
- `broker_identity_injection_failures_total` cuenta las llamadas rechazadas porque faltaba una
  clave de contexto obligatoria; `reason` es siempre `missing_context_key`.

Estos son nombres de instrumentos. Cuando el meter viene de `Metrics::meter()` de
`synapse-proxy`, se aplica la configuración del exportador del proxy: los contadores aparecen
como `broker_mcp_requests_total_total` y `broker_identity_injection_failures_total_total`, las
series llevan `otel_scope_name="sandbox-broker"` y el histograma tiene los mismos buckets por
defecto dimensionados para milisegundos que el del proxy.
