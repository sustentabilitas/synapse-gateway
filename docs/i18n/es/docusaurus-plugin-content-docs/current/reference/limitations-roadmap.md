---
sidebar_position: 4
title: Limitaciones y hoja de ruta
description: Lo que el gateway y sus crates hermanos aún no hacen, y las carencias que debes tener en cuenta al planificar.
---

Esta página reúne lo que Synapse no hace, para que puedas planificar en consecuencia antes de
depender de ello. Cada punto enlaza a la página que lo trata en detalle.

## Campos de la petición {#request-fields}

El gateway acepta cualquier campo de chat de OpenAI, pero solo reenvía algunos y descarta el
resto sin error:

- En el **carril estándar**, se descartan `max_tokens`, `tool_choice`, `top_p`, `stop`, `seed` y
  cualquier otro campo que no figure en
  [`POST /v1/chat/completions`](./http-api.md#post-v1chatcompletions). Por tanto, una respuesta
  puede ser más larga que el `max_tokens` que enviaste. Consulta
  [Llamadas a herramientas](../guides/streaming-and-tools.md#tool-calling) para `tool_choice`.
- En el **carril Vertex nativo**, solo se reenvían `temperature`, `max_tokens`, `tools`,
  `tool_choice` y el bloque `vertex`. `response_format` se ignora (usa
  `vertex.response_schema`), y los mensajes `system` se envían como turnos de usuario. Consulta
  [Otros campos de la petición](../guides/native-vertex.md#other-request-fields).
- Los fragmentos del streaming no llevan `usage`. Los recuentos de tokens van al registro de
  costes y a las métricas.
- Los cuerpos de las peticiones de chat están limitados a 2 MB (`POST /a2a/agents/{id}` y
  `/mcp/{server}` admiten hasta 16 MiB). Envía los medios grandes a Vertex AI mediante una URI de
  Cloud Storage.

## Resiliencia {#resilience}

- **Los reintentos y los circuit breakers solo se aplican al carril estándar.** Cada tramo
  `(provider, model)` del carril estándar tiene su propia política de reintentos y su propio
  circuit breaker, y registra las métricas `synapse_resilience_*` y los logs
  `synapse::resilience`. En los carriles Vertex nativo, Jev y de embeddings, cada tramo tiene
  un intento por petición sin circuit breaker, y el siguiente tramo de la cadena proporciona
  la conmutación por error. Consulta
  [Cadenas de fallback](../guides/fallback-chains.md#the-order-of-legs).

## Tiempos de espera {#timeouts}

- **El carril Vertex nativo no tiene tiempo de espera de primer fragmento ni de inactividad.**
  Solo `SYNAPSE_REQUEST_TIMEOUT_SECS` acota una llamada, y cubre toda la respuesta, así que un
  primer token lento espera el tiempo de espera completo antes de que se pruebe el siguiente
  tramo `vertex`. Consulta [Tiempos de espera](../guides/native-vertex.md#timeouts).
- **El streaming en el carril estándar no tiene tiempo de espera de inactividad** una vez que ha
  llegado el primer fragmento.
- **`SYNAPSE_REQUEST_TIMEOUT_SECS` cubre toda la respuesta** en todos los carriles de modelos, así
  que las generaciones largas fallan a mitad del stream salvo que lo aumentes. Consulta
  [Streaming y llamadas a herramientas](../guides/streaming-and-tools.md#timeouts).

## Observabilidad {#observability}

- **Sin métrica para los chat completions fallidos.** Las métricas de peticiones de chat solo
  cuentan las peticiones que produjeron una respuesta. Mide las tasas de error de chat delante
  del gateway; consulta
  [Qué cuentan las métricas de peticiones](../operating/metrics.md#what-the-request-metrics-count).
- **Los prompts y cuerpos nunca se registran en logs ni en spans.** Los logs estructurados, los logs
  opcionales de acceso HTTP (`SYNAPSE_ACCESS_LOG=true`) y los spans de traza de OpenTelemetry
  capturan deliberadamente solo metadatos, identificadores, decisiones de enrutamiento y recuentos de
  tokens, nunca prompts, respuestas del modelo, cuerpos de petición/respuesta, query strings ni
  credenciales. Consulta [Logs](../operating/logging.md) y
  [Trazas distribuidas](../operating/tracing.md).
- **Peculiaridades de exposición de `synapse-proxy`.** Los contadores del proxy tienen un sufijo
  `_total` duplicado y su histograma de duración tiene buckets dimensionados para milisegundos.
  Consulta [Métricas de synapse-proxy](./metrics-catalogue.md#synapse-proxy).

## Precisión del registro de costes {#cost-ledger-accuracy}

Los costes del registro son estimaciones calculadas a partir de los recuentos de tokens de los
proveedores y de tu `pricing.toml`. La entrada en caché de Vertex nativo se valora a la tarifa
completa, los tokens de razonamiento de Vertex nativo no se cuentan, los intentos fallidos y los
streams abandonados no registran tokens, los modelos de chat sin precio cuestan 0, y se pueden
descartar filas cuando la cola está llena. [Precisión](../guides/cost-ledger.md#accuracy)
explica cada carencia.

## Operación {#operations}

- **Los registros dinámicos A2A y MCP están en memoria, por instancia.** Los agentes y servidores
  MCP registrados en ejecución mediante `/internal/a2a/agents` o `/internal/mcp/servers` solo
  existen en la instancia que recibió la llamada, y se pierden al reiniciar. Declara las entradas
  compartidas en toda la flota en `a2a.toml` y `mcp.toml` o mediante los CRDs de Kubernetes
  `SynapseA2aAgent` y `SynapseMcpServer` (`SYNAPSE_K8S_WATCH=true`); consulta
  [Ejecutar más de una instancia](../deployment/production-checklist.md#running-more-than-one-instance)
  y [Kubernetes y recarga en caliente](../deployment/kubernetes-and-hot-reload.md).
- **SQLite es de un solo nodo.** Varias instancias necesitan un destino compartido, como
  Postgres; consulta [Destinos](../guides/cost-ledger.md#sinks).
- **Las imágenes de Docker son solo `linux/amd64`.** En hosts ARM, ejecútalas con emulación
  mediante `--platform linux/amd64`; consulta [Docker](../deployment/docker.md).

## synapse-mcp {#synapse-mcp}

`synapse-gateway` sirve MCP multitenant gobernado en `/mcp/{server}` y `GET /mcp/servers`, y
`synapse-mcp` ofrece además un router independiente de loopback (`mcp_gateway_router`). Todavía
no se admite:

- **Agregación de herramientas entre servidores.** No hay una superficie de herramientas
  combinada; a cada servidor se accede en su propio path `/mcp/<server>`.
- **Compatibilidad con SSE** para servidores upstream que solo hablan el transporte HTTP+SSE
  heredado.
- **Recursos, prompts y otras capacidades MCP** más allá de `tools/list` y `tools/call`.
- **Vinculaciones concurrentes en `mcp_gateway_router` independiente.** Mientras que
  `synapse-gateway` mantiene un pool de hasta 256 sesiones upstream multitenant concurrentes,
  `synapse-mcp::mcp_gateway_router` independiente usa el `ContextStore` de `synapse-context` (un
  único overlay de identidad activo por proceso de sandbox).
