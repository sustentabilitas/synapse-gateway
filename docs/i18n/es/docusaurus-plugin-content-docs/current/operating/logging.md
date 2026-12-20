---
sidebar_position: 2
title: Logs
description: Qué registra en los logs el gateway de Synapse, formatos de texto plano y JSON estructurado, logs opcionales de acceso HTTP y cómo filtrarlo con RUST_LOG.
---

Lee los logs del gateway para confirmar qué cargó al arrancar, para ver por qué falló un destino
del registro de costes o una decisión de enrutamiento de Jev, para inspeccionar logs de acceso HTTP
de solo metadatos cuando están activados y para detectar problemas de configuración. Los prompts,
las respuestas de los modelos, los cuerpos de petición o respuesta, las query strings y las
credenciales nunca se registran.

## Formato {#format}

`SYNAPSE_LOG_FORMAT` controla cómo formatea el gateway los eventos escritos en la salida estándar
(`text` por defecto, o `json`; los valores desconocidos detienen el arranque).

### Formato de texto plano (`SYNAPSE_LOG_FORMAT=text`) {#plain-text-format}

Por defecto, el gateway escribe una línea por evento con el formato de texto plano del crate
[`tracing`](https://docs.rs/tracing): una marca de tiempo UTC, el nivel, el target (el módulo de
Rust que escribió el log), el contexto del span de petición activo si lo hay, el mensaje y los
campos adicionales.

```text
2026-09-28T20:12:50.594884Z  INFO synapse_gateway: synapse-gateway metrics listening addr=0.0.0.0:9090 otlp=false
2026-09-28T20:12:50.771039Z  INFO synapse::ledger::connect: ledger sink connected backend="postgres"
2026-09-28T20:12:50.779484Z  INFO synapse_gateway: synapse-gateway listening addr=0.0.0.0:8080 auth_mode="disabled" tls=false
```

Las líneas en texto plano incluyen códigos de color ANSI salvo que la variable de entorno `NO_COLOR`
tenga un valor no vacío. Define `NO_COLOR=1` en los contenedores cuando uses
`SYNAPSE_LOG_FORMAT=text`.

### Formato JSON (`SYNAPSE_LOG_FORMAT=json`) {#json-format}

Define `SYNAPSE_LOG_FORMAT=json` para emitir un objeto JSON estructurado en una sola línea por
evento (`flatten_event` activado, con el span `request` activo incluido bajo `"span"`):

```json
{"timestamp":"2026-12-20T09:15:02.418201Z","level":"INFO","message":"route planned","mode":"jev","route":"auto","tier":"fast","outcome":"decided","span":{"name":"request","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","request_id":"msg-corr-42"},"target":"synapse::routing"}
```

Cada evento registrado dentro de una petición HTTP lleva `span.trace_id`, `span.span_id` y
`span.request_id`, que coinciden con el encabezado de respuesta `x-trace-id`, los spans de
OpenTelemetry y el `request_id` del registro de costes.

## Logs de acceso HTTP {#http-access-logs}

El log de acceso HTTP está desactivado por defecto (`SYNAPSE_ACCESS_LOG=false`) para que los
despliegues existentes no aumenten su volumen de logs salvo que se active explícitamente. Define
`SYNAPSE_ACCESS_LOG=true` (o `1`; los valores booleanos desconocidos detienen el arranque) para
emitir un evento `INFO` de solo metadatos bajo el target `synapse::access` cuando termina cada
respuesta HTTP (en respuestas SSE y en streaming, cuando concluye el stream o el cliente se
desconecta):

```json
{"timestamp":"2026-12-20T09:15:02.812904Z","level":"INFO","message":"http access","method":"POST","path":"/v1/chat/completions","status":200,"duration_ms":394,"request_id":"msg-corr-42","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","tenant":"acme","agent_id":"spiffe://prod.acme.internal/ns/ai/sa/researcher","span":{"name":"request","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","request_id":"msg-corr-42"},"target":"synapse::access"}
```

| Campo | Descripción |
|---|---|
| `method` | Método HTTP de la petición (por ejemplo `POST`). |
| `path` | Path de la URL sin ninguna cadena `?query`. |
| `status` | Código de estado HTTP de la respuesta. |
| `duration_ms` | Duración total de extremo a extremo de la petición o del stream en milisegundos. |
| `request_id` | ID de correlación de la petición (`x-synapse-message` si es válido; si no, UUID generado). |
| `trace_id` | `TraceId` W3C de 32 caracteres hexadecimales en minúsculas (también devuelto en `x-trace-id`). |
| `tenant` | Tenant resuelto (tras verificación de token / sobrescritura de Extensión de Servicio, o `SYNAPSE_DEFAULT_TENANT`). |
| `agent_id` | SPIFFE ID de carga de trabajo verificado / `act.sub` cuando hay autenticación; en caso contrario `""`. |

`GET /health` y `GET /metrics` se omiten para que las sondas de actividad y el scraping de
Prometheus nunca inunden el log de accesos. Los cuerpos de petición/respuesta, prompts, respuestas
del modelo, query strings y encabezados nunca se registran.

## Filtrar con `RUST_LOG` {#filter-with-rust_log}

`RUST_LOG` define qué eventos se escriben, con la
[sintaxis de filtros](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html)
de `tracing`. El valor por defecto es `info`. Un valor no válido también equivale a `info`.

| Target | Qué se registra bajo él |
|---|---|
| `synapse_gateway` | El binario: mensajes de arranque y de los listeners. |
| `synapse` | La biblioteca del gateway, como `synapse::ledger::connect`, `synapse::resilience` y `synapse::routing::table`. |
| `synapse::access` | Logs opcionales de acceso HTTP de solo metadatos cuando `SYNAPSE_ACCESS_LOG=true`. |
| `synapse::guard` | Resultados de guardrails distintos de `pass` (`block`, `observe`, `masked`, `flag`) y fallos del clasificador Jev. |
| `synapse::routing` | Decisiones del router Jev y conmutaciones (fallbacks) entre tramos de una ruta. |
| `synapse_a2a` | La carga inicial del registro A2A. |
| Otros | Dependencias, como `sqlx`. |

Ejemplos:

```bash
RUST_LOG=info                     # el valor por defecto
RUST_LOG=warn,synapse=info        # solo advertencias de las dependencias
RUST_LOG=info,sqlx=warn           # oculta los avisos de Postgres al arrancar
RUST_LOG=info,synapse::routing=warn   # omite los eventos "route planned" por petición
RUST_LOG=info,synapse::guard=warn     # solo eventos block y observe (dry-run) de guardrails
```

Con el registro de costes en Postgres, `sqlx` escribe un aviso `info` por cada columna que el
gateway comprueba al crear la tabla `usage_events`, como
`column "user_id" of relation "usage_events" already exists, skipping`. Son inofensivos;
`sqlx=warn` los oculta.

## Qué se registra {#what-is-logged}

### Al arrancar {#at-startup}

| Nivel | Mensaje | Significado |
|---|---|---|
| `INFO` | `synapse-gateway metrics listening` | El listener de métricas está activo; `otlp` indica si el envío por OTLP está activado. |
| `INFO` | `ledger sink connected` | Un destino del registro se conectó; `backend` indica cuál. |
| `ERROR` | `ledger sink connect failed; skipping` | Un destino del registro no pudo conectarse y no registra nada hasta que se reinicie el gateway; `error` indica el motivo. |
| `WARN` | `no ledger sinks available; usage accounting disabled` | No se conectó ningún destino. El gateway sirve peticiones sin registrar el uso. |
| `WARN` | `retrying pubsub ledger connect` | El destino de Pub/Sub está reintentando la conexión. |
| `WARN` | `dropping route legs: ...` | La validación de proveedores `lenient` eliminó los tramos de un proveedor porque falta su credencial. |
| `WARN` | `lenient provider validation pruned the route table` | Resumen de lo que eliminó la validación `lenient`, con el número de alias antes y después. |
| `WARN` | `jev route downgraded to static ...` | Una ruta `jev` perdió su router Jev con la validación `lenient`. |
| `WARN` | `jev route default_tier pruned; re-picked` | El `default_tier` de una ruta `jev` perdió todos sus tramos y otro nivel ocupó su lugar. |
| `INFO` | `a2a seed file absent; starting with empty A2A registry` | No se encontró ningún `a2a.toml`. |
| `INFO` / `WARN` | `seeded a2a agent`, `skipping a2a seed agent: card fetch failed after retries` | Resultados de la carga inicial de A2A, uno por agente. |
| `INFO` | `synapse-gateway listening` | El listener de la API está activo y el gateway está listo. |

Si el gateway no puede arrancar, por ejemplo porque `routes.toml` falta o no es válido, o
porque una credencial de proveedor no está definida con la validación estricta, escribe
`Error:` y la causa en la salida de error estándar y termina con un estado distinto de cero.

### Mientras sirve peticiones {#while-serving}

| Nivel | Target | Mensaje | Significado |
|---|---|---|---|
| `WARN` | `synapse::guard` | `guardrail match` | Un escaneo de guardrails produjo `outcome = "block"` u `outcome = "observe"` (dry-run). Campos: `policy`, `lane`, `direction`, `outcome`, `scanners`. Consulta [Política de guardrails](../configuration/guardrails-policy.md#logs-and-ledger-rows). |
| `INFO` | `synapse::guard` | `guardrail match` | Un escaneo de guardrails produjo `outcome = "masked"` u `outcome = "flag"` (`action = "log"` / severidad `warn`). |
| `WARN` | `synapse::guard` | `jev guard classifier failed after trying all typesafe legs` | El clasificador Jev de una política no dio respuesta válida; `route`, `model`, `error.kind` y `http.status` indican el motivo. |
| `INFO` | `synapse::routing` | `route planned` | Uno por petición en una ruta `jev`, con el modo, el nivel decidido, el resultado, el esfuerzo y las puntuaciones de Jev. Consulta [Router Jev](../guides/jev-router.md#metrics-and-logs). |
| `WARN` | `synapse::routing` | `jev decision timed out; routing to default_tier` | Jev no respondió dentro de `timeout_ms`. |
| `WARN` | `synapse::routing` | `jev decision failed; routing to default_tier` | Jev falló; `error.kind` y `http.status` indican cómo. El cuerpo de la respuesta nunca se registra. |
| `WARN` | `synapse::routing` | `leg failed; falling back to next leg` | Un tramo de la ruta falló y la cadena pasó al siguiente tramo, con `route`, `provider`/`model` fallido, siguiente `provider`/`model` y la causa. Consulta [Cadenas de fallback](../guides/fallback-chains.md). |
| `WARN` | `synapse::resilience` | `retrying outbound call` | Un fallo transitorio (`5xx`, `429`, `408`, timeout/conexión) se está reintentando en el mismo tramo con backoff exponencial (`label`, `attempt`, `next_delay_ms`, `error`). |
| `WARN` / `INFO` | `synapse::resilience` | `circuit breaker opened`, `circuit breaker half-open`, `circuit breaker closed` | El circuit breaker de un proveedor cambió de estado (`name`, `consecutive_failures`). |
| `WARN` | `synapse::ledger` | `ledger write failed` | El único destino del registro rechazó una fila, que se pierde. |
| `WARN` | `synapse::ledger` | `ledger sink write failed` | Uno de varios destinos rechazó una fila; `backend` indica cuál. Los demás destinos sí recibieron la fila. |
| `WARN` | `synapse::ledger` | `ledger background writer stopped` | El escritor del registro terminó; no se registran más filas. |
| `ERROR` | `synapse_gateway` | `metrics server stopped` | El listener de métricas falló. |

Las líneas de fallo del registro llevan el `tenant` de la fila, y `ledger write failed` también
su `request_id`, para que puedas encontrar el uso afectado.

### Qué no se registra {#not-logged}

- **Líneas de acceso por petición por defecto.** `SYNAPSE_ACCESS_LOG` vale `false` por defecto, y
  `/health` y `/metrics` nunca se registran ni siquiera con `SYNAPSE_ACCESS_LOG=true`.
- **Contenido y credenciales.** Los prompts, los mensajes, las respuestas del modelo, los cuerpos de
  petición o respuesta, las query strings, los encabezados (`Authorization`, `DPoP`, `Cookie`) y los
  cuerpos de error de proveedores nunca se registran.

## Trazas {#tracing}

El gateway emite spans de traza distribuida de OpenTelemetry por OTLP/HTTP
(`OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`), propaga los encabezados W3C
`traceparent` y `tracestate` de extremo a extremo entre `synapse-proxy`, las Extensiones de
Servicio, Model Armor, los proveedores de modelos, MCP y A2A, estampa `x-trace-id` en las respuestas
HTTP y adjunta `trace_id`, `span_id` y `request_id` a cada evento de log asociado a una petición.
Consulta [Trazas distribuidas](./tracing.md) para ver la configuración OTLP, el muestreo, la
jerarquía de spans `gen_ai.*` de OpenLLMetry y el comportamiento de los spans en streaming SSE.
