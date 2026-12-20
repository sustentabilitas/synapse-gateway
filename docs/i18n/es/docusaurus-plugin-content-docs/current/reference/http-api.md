---
sidebar_position: 1
title: API HTTP
description: Todos los endpoints que sirve el binario del gateway, con sus formatos de petición y respuesta, los encabezados x-synapse-* y los códigos de error.
---

El binario del gateway sirve tres listeners:

- la **API**, en `SYNAPSE_ADDR` (por defecto `0.0.0.0:8080`), con todos los endpoints de esta
  página salvo las métricas y los endpoints de administración de A2A/MCP;
- el endpoint de **métricas**, en `SYNAPSE_METRICS_ADDR` (por defecto `0.0.0.0:9090`);
- los endpoints **internos de administración**, `/internal/reload`, `/internal/reload/status`,
  `/internal/a2a/*` y `/internal/mcp/*`, en `SYNAPSE_ADMIN_ADDR` (por defecto `127.0.0.1:8081`), o
  en la API detrás de `GatewayAuth` con `shared`.

La autenticación de entrada (`SPIFFE mTLS`, `STS RFC 8693` + `DPoP RFC 9449` y JWTs `OIDC`) se
controla con `SYNAPSE_AUTH_MODE=disabled|permissive|strict`, la autorización estática MCP/A2A se
controla con [`access_policy.toml`](../configuration/access-policy.md), las llamadas externas de
políticas en rutas de Modelos, MCP y A2A se controlan con
[`extensions.toml`](../configuration/service-extensions.md) y los límites de tasa y cuotas móviles
de gasto en USD se controlan con
[`quotas.toml`](../configuration/quotas-and-rate-limiting.md); consulta
[Seguridad](../operating/security.md).

## Endpoints {#endpoints}

| Método | Path | Propósito |
|---|---|---|
| `GET` | `/health` | Comprobación de actividad (liveness). |
| `GET` | `/v1/models` | Lista los alias de las rutas de chat. |
| `POST` | `/v1/chat/completions` | Chat completions compatibles con OpenAI, con o sin streaming. |
| `POST` | `/v1/embeddings` | Embeddings compatibles con OpenAI. |
| `POST` | `/v1beta/models/{model}:{action}` | Passthrough nativo de Gemini a Vertex AI. |
| `POST` | `/v1/models/{model}:{action}` | Passthrough nativo de Gemini a Vertex AI. |
| `POST` | `/google/models/{model}:{action}` | Passthrough nativo de Gemini a Vertex AI. |
| `POST` | `/typesafe/v1/systemone` | Passthrough de Jev a TypeSafe System One. |
| `POST` | `/internal/a2a/agents` | Registra un agente A2A (listener de administración, `SYNAPSE_ADMIN_ADDR`). |
| `DELETE` | `/internal/a2a/agents/{id}` | Elimina un agente A2A (listener de administración, `SYNAPSE_ADMIN_ADDR`). |
| `GET` | `/.well-known/a2a-agent-catalog.json` | Lista los agentes A2A registrados (con URLs reescritas al gateway). |
| `GET` | `/a2a/agents/{id}/.well-known/agent-card.json` | La agent card A2A de un agente (con `url` reescrita). |
| `GET` | `/a2a/agents/{id}/resolve` | El endpoint en el gateway y la agent card de un agente. |
| `POST` | `/a2a/agents/{id}` | Hace de proxy de una petición A2A JSON-RPC 2.0 o SSE hacia un agente registrado. |
| `POST` | `/internal/mcp/servers` | Registra un servidor MCP upstream (listener de administración, `SYNAPSE_ADMIN_ADDR`). |
| `DELETE` | `/internal/mcp/servers/{name}` | Elimina un servidor MCP upstream (listener de administración, `SYNAPSE_ADMIN_ADDR`). |
| `GET` | `/mcp/servers` | Lista los servidores MCP autorizados (con `endpoint_url` reescritos al gateway). |
| `POST` / `GET` / `DELETE` | `/mcp/{server}` | Proxy MCP gobernado sobre Streamable HTTP (`tools/list`, `tools/call`, notificaciones SSE, cierre de sesión). |
| `POST` | `/internal/reload` | Recarga atómicamente en caliente los archivos de configuración y los CRDs de Kubernetes (listener de administración, `SYNAPSE_ADMIN_ADDR`). |
| `GET` | `/internal/reload/status` | Consulta la revisión de configuración activa, los recuentos y el último error de recarga (listener de administración, `SYNAPSE_ADMIN_ADDR`). |
| `GET` | `/metrics` y `/` (puerto de métricas) | Métricas de Prometheus. |

Cualquier otro path devuelve `404` con el cuerpo vacío, y un path conocido con el método
equivocado devuelve `405`.

## Encabezados de petición {#request-headers}

Todos los endpoints salvo los de salud, modelos, descubrimiento/administración de A2A y métricas leen estos encabezados de
atribución opcionales y los anotan en las filas del [registro de costes](../guides/cost-ledger.md)
de la petición. [Atribución por tenant](../guides/tenant-attribution.md#attribution-headers)
explica cada uno.

| Encabezado | Efecto |
|---|---|
| `x-synapse-tenant` | Tenant. Sin él, `SYNAPSE_DEFAULT_TENANT` (por defecto `unattributed`). Puede ser sobrescrito por claims verificadas del token o por una [Extensión de Servicio](../configuration/service-extensions.md#context-enrichment) con `allow_context_override = true`. |
| `x-synapse-workspace` | Workspace dentro del tenant (también sobrescribible mediante `allow_context_override = true`). |
| `x-synapse-user` | Usuario final (sobrescrito por el `sub` verificado bajo `GatewayAuth`, y sobrescribible mediante `allow_context_override = true`). |
| `x-synapse-thread` | Conversación o hilo de agente. |
| `x-synapse-message` | Id de mensaje. En los chat completions y en los passthroughs también se convierte en el id de la petición. |
| `x-synapse-user-task-type` | Tu propia etiqueta para el trabajo, registrada tal como se envía. |
| `x-synapse-ai-task-type` | Sustituye el [tipo de tarea de IA](../guides/tenant-attribution.md#ai-task-types). |
| `traceparent` | Encabezado padre entrante de [W3C Trace Context](https://www.w3.org/TR/trace-context/) (`00-<32-hex-trace-id>-<16-hex-parent-id>-<2-hex-flags>`). Los valores válidos vinculan el span `Server` del gateway y los spans `Client` salientes con la traza del llamante; los valores ausentes, duplicados o mal formados inician una traza raíz nueva sin hacer fallar la petición. Se lee en todos los endpoints que no son sondas. Consulta [Trazas distribuidas](../operating/tracing.md). |
| `tracestate` | Estado de traza opcional de proveedor W3C (`<= 512` bytes ASCII imprimibles), conservado y reenviado junto con un `traceparent` válido. |

## Encabezados de respuesta {#response-headers}

Las respuestas de los chat completions llevan el informe de enrutamiento.
[Router Jev](../guides/jev-router.md#response-headers) describe cuándo aparece cada encabezado.

| Encabezado | Valores |
|---|---|
| `x-synapse-routing` | `static`, `jev` o `static-override`. Siempre presente en los chat completions. |
| `x-synapse-tier` | El nivel cuyo tramo sirvió la petición. |
| `x-synapse-tier-decided` | El nivel que eligió Jev, cuando sirvió otro nivel. |
| `x-synapse-reasoning-effort` | El esfuerzo del tramo que sirvió, o `client` cuando la petición fijó el suyo. |
| `x-synapse-routing-degraded` | `timeout`, `error`, `low_confidence` o `jev_unavailable`. |
| `x-synapse-guard` | `masked` cuando una política de guardrails reescribió texto de la petición. Aparece en chat completions (con o sin streaming), embeddings, el passthrough de Gemini, el passthrough de Jev y `POST /a2a/agents/{id}`. En una chat completion sin streaming o en una respuesta unaria de `POST /a2a/agents/{id}`, también `masked` cuando el escaneo de salida reescribió la respuesta, y `blocked` cuando la bloqueó (`POST /a2a/agents/{id}` también fija `blocked` en un bloqueo de entrada `400`). Consulta [Acciones y enmascaramiento](../configuration/guardrails-policy.md#actions-and-masking) y [Escaneo de salida](../configuration/guardrails-policy.md#output-scanning). |
| `Retry-After` | Segundos (`>= 1`) que debe esperar un cliente limitado antes de reintentar, presente en todas las respuestas `429 Too Many Requests` emitidas por [`quotas.toml`](../configuration/quotas-and-rate-limiting.md#error-responses) o `SynapseQuotaPolicy`. |
| `x-synapse-quota-policy` | Nombre de la regla de cuota que rechazó la petición en una respuesta `429 Too Many Requests`. |
| `x-trace-id` | `TraceId` W3C de 32 caracteres hexadecimales en minúsculas de la petición, presente en todas las respuestas HTTP salvo `/health` y `/metrics`. Coincide con `trace_id` en los logs estructurados y en los spans de OpenTelemetry; consulta [Trazas distribuidas](../operating/tracing.md#response-correlation). |

## Errores {#errors}

Los errores del gateway son JSON con la forma de OpenAI:

```json
{
  "error": {
    "type": "model_not_found",
    "message": "unknown model alias 'chat-typo'",
    "code": "model_not_found"
  }
}
```

| Estado | `code` | Cuándo |
|---|---|---|
| `400` | `invalid_request_error` | La petición no es válida para su ruta, por ejemplo un `routing_strategy` desconocido, un bloque `jev` en el tipo de ruta equivocado, un `dimensions` de embeddings que no coincide, o un `4xx` de Vertex nativo que detiene la cadena. También lo devuelve un passthrough cuyo proveedor no está configurado. |
| `400` | `native_feature_unsupported` | La petición usa funcionalidades de Vertex nativo y la ruta no tiene ningún tramo `vertex`. |
| `400` | `content_blocked` | Una política de guardrails bloqueó la petición. `type` es `content_policy_violation` y un array `scanners` nombra los escáneres (incluidos `model_armor.<filter>`). Consulta [Respuesta de bloqueo](../configuration/guardrails-policy.md#block-response). |
| `403` | `forbidden` | Falló la vinculación de carga de trabajo de entrada, o una [Extensión de Servicio](../configuration/service-extensions.md) denegó la petición de modelo (`PERMISSION_DENIED` en el passthrough de Gemini). |
| `404` | `model_not_found` | El `model` no es un alias de ruta de chat (chat) ni un alias de embeddings (embeddings). |
| `429` | `rate_limit_exceeded` | Se superó la tasa de peticiones (`requests_per_minute`), la tasa de tokens (`tokens_per_minute`) o la concurrencia activa (`max_concurrent`) en una [regla de cuota](../configuration/quotas-and-rate-limiting.md) (`RESOURCE_EXHAUSTED` con `reason = "RATE_LIMIT_EXCEEDED"` en el passthrough de Gemini). Incluye `Retry-After` y `x-synapse-quota-policy`. |
| `429` | `insufficient_quota` | Se agotó el presupuesto móvil en USD (`hourly_usd`, `daily_usd` o `monthly_usd`) en una [regla de cuota](../configuration/quotas-and-rate-limiting.md) (`RESOURCE_EXHAUSTED` con `reason = "INSUFFICIENT_QUOTA"` en el passthrough de Gemini). Incluye `Retry-After` y `x-synapse-quota-policy`. |
| `502` | `all_legs_failed` | Fallaron todos los tramos. Un array `failures` lista el `provider`, el `model` y el `message` de cada tramo. Consulta [Cuando fallan todos los tramos](../guides/fallback-chains.md#when-every-leg-fails). |
| `502` | `upstream_error` | Un proveedor falló donde no era posible ningún fallback más, como el último tramo de Vertex nativo o un tramo de embeddings. |
| `503` | `guard_unavailable` | Un clasificador Jev o una comprobación de Google Cloud Model Armor falló con `on_error = "block"` en modo `block`. Consulta [Clasificador](../configuration/guardrails-policy.md#classifier) y [Google Cloud Model Armor](../configuration/guardrails-policy.md#google-cloud-model-armor). |
| `503` | `extension_unavailable` | Una [Extensión de Servicio](../configuration/service-extensions.md) agotó su timeout, falló en transporte o devolvió una respuesta no válida con `on_error = "deny"`. |

El `message` es legible para personas y puede cambiar entre versiones; para distinguir errores,
usa `code`. Un cuerpo que no es JSON válido, o que no encaja con el esquema del endpoint, se
rechaza antes de llegar al gateway, con un mensaje de texto plano en lugar de esta forma: `400`
para JSON mal formado, `415` sin un encabezado `Content-Type: application/json`, y `422` para un
campo que falta o tiene un tipo incorrecto. Los cuerpos de más de 2 MB se rechazan con `413`
(`POST /a2a/agents/{id}` y `/mcp/{server}` admiten en cambio hasta `16 MiB` y usan sobres de error
JSON-RPC 2.0 para errores de protocolo y de políticas; consulta
[`POST /a2a/agents/{id}`](#post-a2aagentsid) y [Gateway de herramientas MCP](#mcp-tool-gateway)).

Los endpoints passthrough devuelven el estado y el cuerpo del proveedor sin cambios cuando el
proveedor responde. Consulta [Passthrough de Gemini](#gemini-passthrough) y
[Passthrough de Jev](#jev-passthrough).

## `GET /health` {#get-health}

Devuelve `200` con el cuerpo `ok`. No comprueba los proveedores ni el registro de costes; solo
muestra que el proceso está sirviendo HTTP.

## `GET /v1/models` {#get-v1models}

Lista los alias de las rutas de chat de `routes.toml`, ordenados por nombre:

```json
{
  "object": "list",
  "data": [
    { "id": "auto", "object": "model", "owned_by": "synapse" },
    { "id": "chat", "object": "model", "owned_by": "synapse" }
  ]
}
```

Los alias de embeddings no se listan.

## `POST /v1/chat/completions` {#post-v1chatcompletions}

Una petición de chat completion de OpenAI. `model` es un alias de ruta; la ruta decide qué
proveedores y modelos la sirven.

| Campo | Tipo | Descripción |
|---|---|---|
| `model` | string | Obligatorio. Un alias de ruta de `routes.toml`. |
| `messages` | array | Obligatorio. Mensajes de OpenAI: `role`, `content` (una cadena, un array de partes de contenido, o `null` en un turno del asistente con llamadas a herramientas) y, opcionalmente, `tool_calls`, `tool_call_id` y `name`. |
| `stream` | boolean | `true` para server-sent events. Consulta [Streaming](../guides/streaming-and-tools.md#streaming). |
| `temperature` | number | Temperatura de muestreo. |
| `max_tokens` | integer | Límite de tokens de salida. Solo se respeta en el carril Vertex nativo. |
| `response_format` | object | `{"type": "text" \| "json_object" \| "json_schema", "json_schema": {...}}`. Solo en el carril estándar; en el carril Vertex nativo usa `vertex.response_schema`. |
| `tools` | array | Herramientas de función de OpenAI. Consulta [Llamadas a herramientas](../guides/streaming-and-tools.md#tool-calling). |
| `tool_choice` | string or object | Solo se respeta en el carril Vertex nativo. |
| `routing_strategy` | string | `static` o `jev`. Consulta [Anular la decisión por petición](../guides/jev-router.md#override-the-decision-per-request). |
| `vertex` | object | Funcionalidades de Vertex nativo: `cached_content`, `media_uris`, `response_schema`, `thinking_config`. Selecciona el carril Vertex nativo; consulta [Detección de carril](../overview/architecture.md#lane-detection) y la [guía de Vertex nativo](../guides/native-vertex.md). |
| `jev` | object | Preguntas tipadas para el carril Jev: `questions`, `state` opcional, `extract` opcional. Consulta la [guía del carril Jev](../guides/jev-lane.md). |

El gateway acepta cualquier otro campo sin error, pero reenvía muy pocos:

- El **carril estándar** envía al proveedor `messages`, `tools`, `temperature`,
  `response_format` y un `reasoning_effort` de OpenAI. Descarta `max_tokens`, `tool_choice` y
  cualquier otro campo, como `top_p`, `stop` o `seed`.
- El **carril Vertex nativo** envía `messages`, `tools`, `tool_choice`, `temperature`,
  `max_tokens` y el bloque `vertex`. Consulta
  [Otros campos de la petición](../guides/native-vertex.md#other-request-fields).

[Limitaciones](./limitations-roadmap.md#request-fields) lista lo que falta.

### Respuesta {#response}

Una petición sin streaming devuelve un `chat.completion`:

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

- `id` es `chatcmpl-` seguido del id de la petición: el encabezado `x-synapse-message`, o un UUID
  generado.
- `model` es el modelo del tramo que sirvió la petición, no el alias de la ruta.
- `finish_reason` es `stop`, `length`, `tool_calls` o `content_filter`. Una llamada a
  herramienta tiene `content: null` y un array `tool_calls`. `content_filter` significa que el
  escaneo de salida bloqueó la respuesta, y `content` es `""`.
- Una respuesta de [extracción híbrida](../guides/jev-lane.md#hybrid-extraction) añade un objeto
  `jev` con `answers`, `survivors` y `degraded`.

### Respuesta con streaming {#streaming-response}

Con `"stream": true`, la respuesta es `text/event-stream`. Cada evento es un
`chat.completion.chunk` en una línea `data:`, y el stream termina con `data: [DONE]`:

```text
data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":0,"model":"gemini-3.5-flash-lite","choices":[{"index":0,"delta":{"content":"Hel"},"finish_reason":null}]}

data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":0,"model":"gemini-3.5-flash-lite","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]
```

Los fragmentos no llevan `usage` y `created` siempre es `0`. Un fallo después del primer
fragmento llega como un evento cuyo cuerpo es un objeto de error, seguido de `[DONE]`; consulta
[Fallback durante el streaming](../guides/streaming-and-tools.md#fallback-while-streaming).

Cuando el escaneo de salida bloquea una respuesta en streaming, el stream termina con un
fragmento cuyo `finish_reason` es `content_filter`, después un evento de error con `type`
`content_policy_violation`, `code` `content_blocked` y los `scanners` que bloquearon, y después
`[DONE]` (o un evento de error con `type` / `code` `guard_unavailable` si el escaneo de salida en
streaming con Google Cloud Model Armor falla bajo `on_error = "block"`). Consulta
[Escaneo de salida](../configuration/guardrails-policy.md#streaming-responses) y
[Google Cloud Model Armor](../configuration/guardrails-policy.md#google-cloud-model-armor).

## `POST /v1/embeddings` {#post-v1embeddings}

| Campo | Tipo | Descripción |
|---|---|---|
| `model` | string | Obligatorio. Un alias de embeddings de la tabla `embeddings` de `routes.toml`. |
| `input` | string or array of strings | Obligatorio. Los textos que se van a convertir en embeddings. |
| `dimensions` | integer | Opcional. Debe ser igual al `dimensions` del alias. |

La respuesta es una `list` de OpenAI de objetos `embedding`, en el orden de la entrada, con
`usage.prompt_tokens` y `usage.total_tokens`. El `model` de la respuesta es el alias. Consulta
[Enviar una petición](../guides/embeddings.md#send-a-request).

## Passthrough de Gemini {#gemini-passthrough}

`POST /v1beta/models/{model}:{action}`, `POST /v1/models/{model}:{action}` y
`POST /google/models/{model}:{action}` se comportan igual; los tres prefijos corresponden a las
versiones de la API que usan los SDK de Gemini de Google. El cuerpo es una petición de Gemini,
que se reenvía tal cual a Vertex AI con las credenciales del gateway.

- `{model}` es un alias de ruta o un nombre de modelo de Vertex AI, y `{action}` es la parte
  que va tras los últimos dos puntos, como `generateContent`, `streamGenerateContent` o
  `countTokens`.
- `streamGenerateContent` con `?alt=sse` transmite la respuesta en streaming.
- `generateContent` y `streamGenerateContent` escriben una fila en el registro de costes con el
  carril `passthrough`. Ante una respuesta `5xx`, `429` o `408` o un error de conexión, prueban
  los siguientes tramos `vertex` de la ruta que lista el modelo; consulta
  [Clientes del SDK de Gemini](../guides/native-vertex.md#gemini-sdk-clients).
- Las demás acciones se reenvían una sola vez, sin fila en el registro de costes.
- Un modelo que ninguna ruta lista se reenvía en un único intento solo con
  `SYNAPSE_PASSTHROUGH_MODELS=any`; por defecto recibe `404`.
- Las llamadas con streaming (`?alt=sse`) pueden durar hasta una hora. Todas las demás están
  acotadas por `SYNAPSE_REQUEST_TIMEOUT_SECS`.
- El estado y el cuerpo de Vertex AI se devuelven sin cambios. Un error de conexión en el último
  intento devuelve `502` con el código `upstream_error`. Si el gateway no tiene ningún proyecto
  de Vertex AI configurado, el endpoint devuelve `400`.

Todas las acciones salvo `countTokens` y `computeTokens` se escanean con la política de la
ruta o, si no, `default`, y un id de modelo con la política de cada ruta que lo incluye (consulta
[Qué se escanea](../configuration/guardrails-policy.md#what-is-scanned)).
Con `SYNAPSE_PASSTHROUGH_MODELS=routed` (el valor por defecto), un modelo que no es ni un alias
de ruta ni un tramo `vertex` recibe `404`. Los errores del propio gateway en este endpoint usan
la forma de error de Google.

## Passthrough de Jev {#jev-passthrough}

`POST /typesafe/v1/systemone` reenvía tal cual un cuerpo `{state, questions}` de TypeSafe System
One con la `TYPESAFE_API_KEY` del gateway. El cuerpo debe ser un objeto JSON; si no tiene
`model`, el gateway fija `jev-latest`. El estado y el cuerpo de TypeSafe se devuelven sin
cambios, y el uso se anota en el registro de costes con el carril `passthrough`. Sin
`TYPESAFE_API_KEY`, el endpoint devuelve `400`. Las peticiones se escanean con la política
`default`. Consulta
[Passthrough de Jev](../guides/jev-lane.md#jev-passthrough).

## Registro de agentes A2A {#a2a-agent-registry}

El binario del gateway sirve un registro en memoria y un proxy de plano de datos de agentes A2A,
cargado al arrancar desde `a2a.toml` (consulta
[Claves de configuración](./configuration-keys.md#a2atoml)). Cada instancia del gateway tiene su
propio registro. Los endpoints de administración se sirven en `SYNAPSE_ADMIN_ADDR` (por defecto
`127.0.0.1:8081`), no en el puerto de la API, salvo que se configure como `shared`. El
descubrimiento público y `POST /a2a/agents/{id}` se sirven en el puerto de la API detrás de
`GatewayAuth`.

### `POST /internal/a2a/agents` {#post-internala2aagents}

Registra un agente. Todos los campos salvo `ttl_seconds` y `policy` son obligatorios:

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

Devuelve `204`. `id` debe tener `1..=128` caracteres ASCII `[A-Za-z0-9._-]` (distinto de `.` y
`..`), o el endpoint devuelve `400`. Si el id ya está registrado, se conserva la entrada
existente y la petición devuelve igualmente `204`. Con `ttl_seconds`, el agente desaparece del
catálogo ese número de segundos después del registro. `policy` indica la política de guardrails
aplicada en `POST /a2a/agents/{id}` (por defecto `"default"`).

### `DELETE /internal/a2a/agents/{id}` {#delete-internala2aagentsid}

Elimina el agente. Devuelve `204`, exista o no el id.

:::warning
Los endpoints `/internal/` no tienen autenticación. Bloquéalos en tu proxy; consulta
[Los endpoints de administración de A2A están abiertos](../operating/security.md#the-a2a-admin-endpoints-are-open).
:::

### `GET /.well-known/a2a-agent-catalog.json` {#get-well-knowna2a-agent-catalogjson}

Lista los agentes vigentes (filtrados por [`access_policy.toml`](../configuration/access-policy.md)
cuando está activa, protegidos por [Extensiones de Servicio](../configuration/service-extensions.md)
con `surface = "a2a"`, que devuelven `403` al denegar o `503` si no están disponibles, y limitados
por [`quotas.toml`](../configuration/quotas-and-rate-limiting.md), que devuelve `429` con
`Retry-After` y `x-synapse-quota-policy`) con `endpoint_url` y `card_url` reescritos al propio
origen del gateway
(`SYNAPSE_PUBLIC_URL`, o derivado del encabezado `Host` validado y del esquema TLS del listener):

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

### `GET /a2a/agents/{id}/.well-known/agent-card.json` {#get-a2aagentsidwell-knownagent-cardjson}

Devuelve la agent card del agente con el campo `"url"` de nivel superior reescrito a
`{gateway}/a2a/agents/{id}`, `403 Forbidden` cuando lo deniega `access_policy.toml` o una Extensión
de Servicio, `429 Too Many Requests` (`Retry-After`, `x-synapse-quota-policy`) cuando lo limita
`quotas.toml`, `503 Service Unavailable` cuando una Extensión de Servicio falla con
`on_error = "deny"`, o `404` con el cuerpo vacío cuando es desconocido o ha caducado.

### `GET /a2a/agents/{id}/resolve` {#get-a2aagentsidresolve}

Devuelve `{"id", "endpoint_url", "card_url", "card"}` para el agente con `endpoint_url`,
`card_url` y `card["url"]` reescritos a la URL de proxy del gateway, `403 Forbidden` cuando lo
deniega `access_policy.toml` o una Extensión de Servicio, `429 Too Many Requests` (`Retry-After`,
`x-synapse-quota-policy`) cuando lo limita `quotas.toml`, `503 Service Unavailable` cuando una
Extensión de Servicio falla con `on_error = "deny"`, o `404` con el cuerpo vacío cuando es
desconocido o ha caducado.

### `POST /a2a/agents/{id}` {#post-a2aagentsid}

Reenvía una única petición JSON-RPC 2.0 al `endpoint_url` de origen registrado del agente (límite
de cuerpo de `16 MiB`, redirecciones HTTP desactivadas) y devuelve una respuesta JSON unaria o un
stream SSE `text/event-stream` (límite de `4 MiB` por trama, tiempo máximo de stream de `3600s`).

- Elimina los encabezados entrantes `Authorization`, `DPoP`, `Cookie` y `x-synapse-*` del cliente,
  y sella encabezados verificados `x-request-id`, `x-synapse-tenant`, `x-synapse-workspace`,
  `x-synapse-user`, `x-synapse-agent-id` y W3C `traceparent` / `tracestate` en la llamada al agente.
- Revisa las cargas `TextPart` y `DataPart` estructuradas de entrada y salida bajo la `policy` del
  agente (por defecto `"default"`, `lane="a2a"`), omitiendo los métodos de control de solo lectura
  (`tasks/get`, `tasks/cancel`, `tasks/resubscribe`,
  `tasks/pushNotificationConfig/{get,list,delete}` y `agent/authenticatedExtendedCard`) y los
  turnos `"user"` repetidos en `result.history`.
- Enmascara las coincidencias in situ (`x-synapse-guard: masked`).
- Devuelve sobres de error JSON-RPC 2.0 en caso de fallo:
  - `400 Bad Request` + `-32700` (`Parse error`) en JSON mal formado.
  - `400 Bad Request` + `-32600` (`Invalid Request`) en un segmento de path `{id}` no válido o un
    sobre JSON-RPC 2.0 de petición única no válido (array por lotes, falta de `"2.0"`,
    `id`/`method`/`params` no válidos o campos desconocidos de nivel superior).
  - `413 Payload Too Large` + `-32600` cuando el cuerpo de la petición supera `16 MiB`.
  - `403 Forbidden` + `-32005` cuando `access_policy.toml` o una Extensión de Servicio con
    `surface = "a2a"` deniega el acceso del cliente a `{id}`.
  - `404 Not Found` + `-32004` cuando el `id` del agente es desconocido o ha caducado.
  - `429 Too Many Requests` (`Retry-After`, `x-synapse-quota-policy`) + `-32004`
    (`"quota exceeded: ..."`) cuando una [regla de cuota](../configuration/quotas-and-rate-limiting.md)
    con `surface = "a2a"` rechaza la llamada (registra `status = "rate_limited"` en la fila
    `a2a_call` del registro de costes).
  - `400 Bad Request` (`x-synapse-guard: blocked`) + `-32001` en bloqueo por política de entrada;
    `200 OK` (`x-synapse-guard: blocked`) + `-32001` en bloqueo de salida unaria; trama SSE
    terminal `-32001` en bloqueo de salida en streaming.
  - `503 Service Unavailable` + `-32002` cuando un clasificador Jev o Google Cloud Model Armor
    falla con `on_error = "block"` (o como trama SSE terminal `-32002` en salida en streaming), o
    cuando una Extensión de Servicio con `surface = "a2a"` falla con `on_error = "deny"`.
  - `502 Bad Gateway` + `-32003` cuando el agente de origen es inalcanzable, supera `16 MiB`
    (unario) o emite una trama SSE `> 4 MiB` (trama SSE terminal `-32003`).
- Registra métricas `synapse_a2a_*` y una fila `a2a_call` en el registro de costes. Consulta
  [Descubrimiento y proxy](../synapse-family/a2a/discovery.md#post-a2aagentsid).

## Gateway de herramientas MCP {#mcp-tool-gateway}

El binario del gateway sirve un registro en memoria y un proxy MCP multitenant gobernado sobre
Streamable HTTP, cargado al arrancar desde `mcp.toml` (`SYNAPSE_MCP_PATH`; consulta
[Claves de configuración](./configuration-keys.md#mcptoml)). Las rutas de administración se sirven
en `SYNAPSE_ADMIN_ADDR` (por defecto `127.0.0.1:8081`, o en `SYNAPSE_ADDR` detrás de `GatewayAuth`
con `shared`). `GET /mcp/servers` y `/mcp/{server}` se sirven en `SYNAPSE_ADDR` detrás de
`GatewayAuth` y [`access_policy.toml`](../configuration/access-policy.md).

### `POST /internal/mcp/servers` {#post-internalmcpservers}

Registra o sustituye en caliente un servidor MCP Streamable HTTP upstream:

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

Devuelve `204 No Content`, o `400 Bad Request` si `name` (`1..=128` caracteres ASCII
`[A-Za-z0-9._-]`, distinto de `.` y `..`), `url` (`http://` o `https://`, host no vacío, sin
userinfo ni fragmento) o `headers` (nombres y valores HTTP válidos sin CR/LF) no superan la
validación. `ttl_seconds`, `policy` y `headers` son opcionales.

### `DELETE /internal/mcp/servers/{name}` {#delete-internalmcpserversname}

Elimina el registro del servidor. Devuelve `204 No Content` existiera o no `name`.

### `GET /mcp/servers` {#get-mcpservers}

Lista los servidores MCP vigentes que el cliente tiene permitido usar según `access_policy.toml`
(tras ejecutar cualquier [Extensión de Servicio](../configuration/service-extensions.md) con
`surface = "mcp"`, que devuelve `403 Forbidden` si deniega o `503 Service Unavailable` con
`on_error = "deny"`, y las [reglas de cuota](../configuration/quotas-and-rate-limiting.md) con
`surface = "mcp"`, que devuelven `429 Too Many Requests` con `Retry-After` y
`x-synapse-quota-policy`), reescribiendo cada `endpoint_url` a `{gateway}/mcp/{name}`
(`SYNAPSE_PUBLIC_URL`, o `Host` validado + esquema TLS del listener) sin exponer nunca las URLs
upstream, `policy` ni los `headers` de salida:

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

Sirve el transporte MCP Streamable HTTP (límite de cuerpo de `16 MiB`; `413 Payload Too Large` por
encima de `16 MiB`, `400 Bad Request` ante segmentos `{server}` mal formados o encabezados
`Mcp-Session-Id` / `Content-Length` no válidos):

- **Propiedad de sesión y compuerta RBAC HTTP:** el RBAC a nivel de servidor se ejecuta antes de
  asignar una sesión. Cada `Mcp-Session-Id` emitido queda vinculado a
  `(server, tenant, workspace, user, agent_id, scopes)` en una tabla LRU de 1024 sesiones; la
  reutilización de una sesión desde otro principal u otro servidor, o las peticiones `GET` /
  `DELETE` denegadas, devuelven `403 Forbidden`.
- **Pool de credenciales de salida e identidad:** mantiene un pool LRU de hasta 256 clientes
  `rmcp` upstream concurrentes indexado por `(server, upstream_url, headers)`, combinando los
  `headers` estáticos del backend (de `mcp.toml` o `/internal/mcp/servers`) con los encabezados
  verificados `x-synapse-tenant`, `x-synapse-workspace`, `x-synapse-user` y
  `x-synapse-agent-id`.
- **RBAC por herramienta y guardrails (`GuardLane::Mcp`):** filtra `tools/list` a las herramientas
  autorizadas, protege `tools/call` con `access_policy.toml` e inspecciona/enmascara in situ los
  `arguments` y `CallToolResult` (`Text`, `EmbeddedResource`, `ResourceLink`, `structured_content`)
  bajo la `policy` de `guardrails.toml` del servidor (`"default"` por defecto).
- **Códigos de error JSON-RPC de MCP:**
  - `-32003`: acceso denegado por RBAC o por una Extensión de Servicio con `surface = "mcp"` (`tools/list` o `tools/call`).
  - `-32001`: argumentos de entrada o salida de la herramienta bloqueados por `guardrails.toml` (`data.type = "content_policy_violation"`).
  - `-32002`: clasificador Jev o Google Cloud Model Armor no disponible con `on_error = "block"`, o Extensión de Servicio no disponible con `on_error = "deny"`.
  - `-32004`: servidor MCP desconocido o caducado (`"Unknown or expired MCP server '<server>'"`), o
    cuota superada en `tools/list` o `tools/call` (`"quota exceeded: ..."`; las llamadas
    `tools/call` rechazadas también registran `status = "rate_limited"` en la fila `mcp_call` del
    registro de costes).
  - `-32603`: servidor MCP upstream no disponible o con timeout (`"upstream MCP server unavailable"`).
- Registra métricas `synapse_mcp_*` y `synapse_rbac_decisions_total` y escribe filas `mcp_call` en
  el [registro de costes](../guides/cost-ledger.md). Consulta
  [synapse-mcp](../synapse-family/mcp/overview.md).

## Recarga de configuración en caliente {#configuration-hot-reload}

Se sirve en `SYNAPSE_ADMIN_ADDR` (por defecto `127.0.0.1:8081`, o en `SYNAPSE_ADDR` detrás de
`GatewayAuth` con `SYNAPSE_ADMIN_ADDR=shared`). Consulta
[Kubernetes y recarga en caliente](../deployment/kubernetes-and-hot-reload.md).

### `POST /internal/reload` {#post-internalreload}

Construye, valida de forma cruzada e intercambia atómicamente una `GatewaySnapshot` candidata
(además de reconciliar las entradas declarativas de los registros A2A y MCP) a partir de los
archivos TOML configurados y, cuando `SYNAPSE_K8S_WATCH=true`, de los CRDs de Kubernetes en caché.

Devuelve `200 OK` con un resumen JSON `ReloadSummary` cuando el intercambio tiene éxito:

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

Si cualquier archivo o CRD falla al analizarse, al expandir `${ENV_VAR}`, al validar proveedores, al
obtener agent cards de A2A o en las comprobaciones de referencias de políticas de guardrails, la
instantánea y los registros activos permanecen intactos y el endpoint devuelve
`422 Unprocessable Entity`:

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

Devuelve `200 OK` con el `ReloadSummary` activo (`status: "ok"`), incluyendo `"last_error"` cuando el
intento de recarga más reciente (desde HTTP, `SIGHUP`, vigilancia de archivos o watch de CRDs de
Kubernetes) falló y se revirtió. `"last_error"` se omite en cuanto una recarga posterior tiene
éxito.

## Métricas {#metrics}

`GET /metrics` y `GET /` en el puerto de métricas devuelven el formato de texto de Prometheus.
Consulta [Métricas](../operating/metrics.md) y el [catálogo de métricas](./metrics-catalogue.md).
