---
sidebar_position: 2
title: Claves de configuración
description: Todas las claves de todos los archivos de configuración del gateway, con su tipo, si son obligatorias y su valor por defecto.
---

Esta página lista todas las claves que el gateway lee de sus archivos TOML, en una sola página
para consultarlas. Las [páginas de configuración](../configuration/environment-variables.md)
explican qué hacen las claves y cómo se combinan; cada sección de abajo enlaza a su página.

El gateway carga todos los archivos al arrancar y puede recargarlos en caliente de forma atómica en
ejecución sin interrumpir los streams en curso mediante `POST /internal/reload`, `SIGHUP`,
`SYNAPSE_CONFIG_WATCH=true` (sondeando cada `SYNAPSE_CONFIG_WATCH_INTERVAL_SECS`) o el controlador
Watch de CRDs de Kubernetes (`SYNAPSE_K8S_WATCH=true`, configurado con `SYNAPSE_K8S_API_URL`,
`SYNAPSE_K8S_NAMESPACE`, `SYNAPSE_K8S_TOKEN_PATH` y `SYNAPSE_K8S_CA_PATH`), y drena limpiamente al
recibir `SIGTERM` dentro de `SYNAPSE_SHUTDOWN_TIMEOUT_SECS`; consulta
[Kubernetes y recarga en caliente](../deployment/kubernetes-and-hot-reload.md). Salvo en
`access_policy.toml`, `extensions.toml`, `quotas.toml` y `[guardrails.<name>.model_armor]` (que
usan `deny_unknown_fields` y rechazan claves desconocidas), las claves que el gateway no
conoce se ignoran sin error, así que una clave opcional mal escrita no tiene ningún efecto sin que
nada te avise.

## Archivos {#files}

| Archivo | Variable de ruta | Ruta por defecto | Si falta el archivo |
|---|---|---|---|
| `routes.toml` | `SYNAPSE_ROUTES_PATH` | `config/routes.toml` | El gateway no arranca (salvo con `SYNAPSE_K8S_WATCH=true`, que arranca con una tabla base vacía superpuesta por CRDs `SynapseRoute`). |
| `pricing.toml` | `SYNAPSE_PRICING_PATH` | `config/pricing.toml` | El gateway no arranca (salvo con `SYNAPSE_K8S_WATCH=true`). |
| `guardrails.toml` | `SYNAPSE_GUARDRAILS_PATH` | `config/guardrails.toml` | El gateway no arranca, salvo con `SYNAPSE_GUARDRAILS=optional` (guardrails desactivados) o si los CRDs `SynapseGuardrailPolicy` aportan las políticas requeridas. |
| `harnesses.toml` | `SYNAPSE_HARNESSES_PATH` | `config/harnesses.toml` | No se cargan semillas de arnés UHP ni rutas 2D de arnés. Consulta [Enrutador Jev 2D de arneses](../guides/jev-harness-router.md). |
| `ai_task_types.toml` | `SYNAPSE_AI_TASK_TYPES_PATH` | `config/ai_task_types.toml` | Todas las peticiones registran el tipo de tarea de IA `simple` (salvo que lo sustituya `x-synapse-ai-task-type` o `SynapseRoute.spec.aiTaskType`). |
| `a2a.toml` | `SYNAPSE_A2A_PATH` | `config/a2a.toml` | El registro A2A arranca vacío (salvo que lo pueblen CRDs `SynapseA2aAgent`). |
| `mcp.toml` | `SYNAPSE_MCP_PATH` | `config/mcp.toml` | El registro MCP arranca vacío (salvo que lo pueblen CRDs `SynapseMcpServer`). |
| `access_policy.toml` | `SYNAPSE_ACCESS_POLICY_PATH` | `config/access_policy.toml` | Permisivo con `SYNAPSE_ACCESS_POLICY_MODE=optional` (por defecto) o `disabled` salvo que exista un CRD `SynapseAccessPolicy`; se niega a arrancar con `required` si no existe ni archivo ni CRD. |
| `extensions.toml` | `SYNAPSE_EXTENSIONS_PATH` | `config/extensions.toml` | Arranca sin extensiones con `SYNAPSE_EXTENSIONS_MODE=optional` (por defecto) o `disabled`; se niega a arrancar con `required` (y falla en cerrado ante enlaces simbólicos rotos, directorios o errores de permisos). |
| `quotas.toml` | `SYNAPSE_QUOTAS_PATH` | `config/quotas.toml` | Arranca sin límites de tasa ni cuotas con `SYNAPSE_QUOTAS_MODE=optional` (por defecto) o `disabled` salvo que exista un CRD `SynapseQuotaPolicy`; se niega a arrancar con `required` si no existe ni archivo ni CRD (y falla en cerrado ante enlaces simbólicos rotos, directorios o errores de permisos). Consulta [Cuotas y limitación de tasa](../configuration/quotas-and-rate-limiting.md). |

Un archivo que existe pero no se puede analizar, o que no supera la validación, detiene el
gateway al arrancar (o rechaza una recarga en caliente candidata con `422 Unprocessable Entity`
manteniendo activa la instantánea en curso) con un mensaje que indica el problema. Los logs a nivel
de proceso y la exportación de métricas y trazas de OpenTelemetry se configuran mediante variables
de entorno (`SYNAPSE_LOG_FORMAT`, `SYNAPSE_ACCESS_LOG`, `OTEL_EXPORTER_OTLP_ENDPOINT`,
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `OTEL_SERVICE_NAME`, `OTEL_TRACES_SAMPLER` y
`OTEL_TRACES_SAMPLER_ARG`); consulta
[Variables de entorno](../configuration/environment-variables.md#telemetry) y
[Trazas distribuidas](../operating/tracing.md).

## `routes.toml` {#routestoml}

Rutas de chat y alias de embeddings. Consulta [Rutas](../configuration/routes.md).

El archivo debe contener una tabla `routes`, aunque todos los alias que necesites sean alias de
embeddings. Un archivo con solo tablas `[embeddings.*]` no se carga.

### `[routes."<alias>"]` {#routesalias}

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
|---|---|---|---|---|
| `legs` | array of leg tables | Sí, en rutas estáticas | — | La cadena de fallback. Debe estar ausente o vacía en una ruta `jev`. |
| `strategy` | string | No | `"static"` | `"static"` o `"jev"`. |
| `policy` | string | No | la política `default` | Nombre de la política de guardrails de `guardrails.toml`. |
| `jev_router` | table | Sí, en rutas `jev` | — | Ajustes de la decisión. Consulta [más abajo](#routesaliasjev_router). |
| `tiers` | array of tier tables | Sí, en rutas `jev` | — | De 2 a 10 niveles, del más fácil al más difícil. Consulta [más abajo](#routesaliastiers). |

### Tabla de tramo {#leg-table}

Se usa en `legs`, en los `legs` de cada nivel y en los alias de embeddings.

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
|---|---|---|---|---|
| `provider` | string | Sí | — | `vertex`, `openai`, `qwen`, `oai_compat` o `typesafe`. Los tramos de embeddings admiten `vertex` y `openai`. Consulta [Proveedores](../configuration/providers.md). |
| `model` | string | Sí | — | El nombre del modelo del proveedor, enviado tal cual. |
| `region` | string | No | `VERTEX_LOCATION` | Ubicación de Vertex para este tramo en el carril Vertex nativo. Se ignora en los demás casos. |

### `[routes."<alias>".jev_router]` {#routesaliasjev_router}

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
|---|---|---|---|---|
| `default_tier` | string | Sí | — | Nivel que se usa cuando Jev no puede decidir. Debe nombrar un nivel. |
| `model` | string | No | `"jev-latest"` | Modelo de Jev que toma la decisión. |
| `timeout_ms` | integer | No | `400` | Tiempo límite de la decisión en milisegundos. Mayor que 0. |
| `min_confidence` | float | No | `0.5` | Por debajo de esta confianza, sirve `default_tier`. De 0 a 1. |
| `reasoning_threshold` | float | No | `0.7` | A partir de este valor (incluido), el esfuerzo sube un paso. De 0 a 1. |

Consulta [Claves de `jev_router`](../configuration/routes.md#jev_router-keys).

### `[[routes."<alias>".tiers]]` {#routesaliastiers}

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
|---|---|---|---|---|
| `name` | string | Sí | — | Único, no vacío, ASCII imprimible. |
| `description` | string | Sí | — | El trabajo para el que sirve este nivel. No vacío. |
| `effort` | string | Sí | — | `none`, `minimal`, `low`, `medium`, `high`, `xhigh` o `max`. |
| `legs` | array of leg tables | Sí | — | Al menos un tramo; sin tramos `typesafe`. |

Consulta [Claves de nivel](../configuration/routes.md#tier-keys).

### `[embeddings."<alias>"]` {#embeddingsalias}

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
|---|---|---|---|---|
| `dimensions` | integer | Sí | — | Tamaño del vector de salida. Mayor que 0. |
| `legs` | array of leg tables | Sí | — | Al menos un tramo. |
| `policy` | string | No | la política `default` | Nombre de la política de guardrails de `guardrails.toml`. |

Consulta [Alias de embeddings](../configuration/routes.md#embedding-aliases).

## `pricing.toml` {#pricingtoml}

Precios para el registro de costes. Consulta [Precios](../configuration/pricing.md).

Cada clave de nivel superior es una cadena `"<provider>:<model>"`, y su valor es una tabla:

| Clave | Tipo | Obligatoria | Descripción |
|---|---|---|---|
| `input` | float | Sí | USD por 1,000,000 de tokens de entrada. |
| `output` | float | Sí | USD por 1,000,000 de tokens de salida. |

```toml
"openai:gpt-4o-mini" = { input = 0.15, output = 0.60 }
```

Una clave de nivel superior cuyo valor no sea una tabla así detiene el gateway. Un archivo vacío
es válido.

## `guardrails.toml` {#guardrailstoml}

Políticas de guardrails con nombre. Consulta
[Política de guardrails](../configuration/guardrails-policy.md).

### `[guardrails.<name>]` {#guardrailsname}

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
|---|---|---|---|---|
| `scanners` | array | Sí | — | Nombres de escáneres de entrada, o tablas de escáner. Usa `[]` para no escanear tramos de entrada. |
| `mode` | string | No | `"block"` | `"block"` (aplicar bloqueos y máscaras) u `"observe"` (modo dry-run). |
| `classifier` | table | No | — | Tabla del clasificador `noul` de TypeSafe Jev. Consulta [Clasificador](#guardrailsnameclassifier). |
| `model_armor` | table | No | — | Tabla de saneamiento v1 de Google Cloud Model Armor. Consulta [Model Armor](#guardrailsnamemodel_armor). |
| `output_scanners` | array | No | `[]` | Nombres o tablas de escáneres de salida aplicados a las respuestas del asistente en chat completions, a las respuestas A2A en `POST /a2a/agents/{id}` y a los resultados de herramientas MCP en `/mcp/{server}`. |
| `output_holdback_chars` | integer | No | `256` | Caracteres retenidos mientras se escanea una respuesta de chat en streaming (mínimo `1`). |

### Tabla de escáner {#scanner-table}

Un escáner es un nombre sin más, como `"secrets"`, o una tabla:

| Clave | Tipo | Usada por | Descripción |
|---|---|---|---|
| `type` | string | todos los escáneres | Obligatoria. El nombre del escáner: `prompt_injection`, `role_override`, `secrets`, `pii`, `invisible_text`, `token_limit`, `ban_substrings`, `isolation_bypass`, `data_exfil` o `script_mix`. |
| `action` | string | todos los escáneres | Opcional. `"block"`, `"mask"` (válida en `secrets`, `pii`, `ban_substrings`) o `"log"`. Sustituye la severidad por defecto del escáner. |
| `max_chars` | integer | `token_limit` | Obligatoria para `token_limit`. Longitud máxima de la entrada en caracteres. |
| `substrings` | array of strings | `ban_substrings` | Obligatoria para `ban_substrings`, no vacía. |
| `severity` | string | `ban_substrings` | `block` (por defecto), `warn` o `info`. |
| `threshold` | integer | `script_mix` | Caracteres fuera del alfabeto dominante antes de marcar la petición. Por defecto `2`. |

### `[guardrails.<name>.classifier]` {#guardrailsnameclassifier}

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
|---|---|---|---|---|
| `route` | string | Sí | — | Alias de ruta en `routes.toml` cuyos tramos `typesafe` evalúan las preguntas del clasificador. |
| `on_error` | string | No | `"allow"` | `"allow"` o `"block"` cuando todos los tramos `typesafe` fallan o devuelven una respuesta mal formada. |
| `questions.<q>.instructions` | string | Sí | — | Pregunta `noul` en lenguaje natural evaluada por TypeSafe Jev sobre la entrada enmascarada. |
| `questions.<q>.threshold` | float | Sí | — | Umbral de puntuación en `(0.0, 1.0]`. Las puntuaciones `>= threshold` cuentan como coincidencia. |
| `questions.<q>.action` | string | No | `"block"` | `"block"` o `"log"`. (`"mask"` no se admite en preguntas del clasificador.) |

Consulta [Escáneres](../configuration/guardrails-policy.md#scanners) y
[Clasificador](../configuration/guardrails-policy.md#classifier).

### `[guardrails.<name>.model_armor]` {#guardrailsnamemodel_armor}

Usa `deny_unknown_fields`: las claves desconocidas detienen el arranque. Consulta
[Google Cloud Model Armor](../configuration/guardrails-policy.md#google-cloud-model-armor).

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
|---|---|---|---|---|
| `template` | string | Sí | — | ID corto de plantilla (`[A-Za-z0-9._-]+`) o nombre de recurso completo `"projects/<p>/locations/<l>/templates/<t>"`. |
| `project` | string | Condicional | `VERTEX_PROJECT_ID` / `VERTEX_PROJECT` | ID de proyecto de GCP cuando `template` es un ID corto (si también se define junto a un nombre completo, debe coincidir). |
| `location` | string | Condicional | `VERTEX_LOCATION` | Ubicación regional de GCP (`!= "global"`). |
| `endpoint` | string | No | `"https://modelarmor.<location>.rep.googleapis.com"` | URL base `http://` o `https://` alternativa (host no vacío, sin userinfo, query ni fragmento). |
| `direction` | string | No | `"both"` | `"input"`, `"output"` o `"both"`. |
| `sdp_action` | string | No | `"block"` | `"block"` o `"mask"` (aplica `deidentifyResult.data.text` de SDP in situ cuando solo coincidió SDP). |
| `on_error` | string | No | `"allow"` | `"allow"` o `"block"` (`503` `guard_unavailable` / SSE `guard_unavailable` / JSON-RPC `-32002` en modo `block`). |
| `timeout_ms` | integer | No | `5000` | Tiempo de espera HTTP por RPC en milisegundos (`1..=60000`). |
| `stream_chunk_chars` | integer | No | `1024` | Tamaño de ventana agrupada de caracteres (`>= 64`) en salida SSE de chat en streaming. |

## `ai_task_types.toml` {#ai_task_typestoml}

Asigna alias de ruta al tipo de tarea de IA de las filas del registro de costes. Consulta
[Tipos de tarea de IA](../guides/tenant-attribution.md#ai-task-types).

Cada clave de nivel superior es un nombre de tipo de tarea, y su valor es un array de alias de
ruta, de chat o de embeddings:

```toml
conversation = ["chat", "support-bot"]
extraction = ["invoice-extract"]
```

Un alias listado bajo dos tipos de tarea detiene el gateway. Los alias no listados se resuelven a
`simple`.

## `a2a.toml` {#a2atoml}

Agentes que se registran en el registro A2A del gateway al arrancar. Cada agente es una tabla
`[[a2a_agents]]`:

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
|---|---|---|---|---|
| `id` | string | Sí | — | Id en el registro, usado en `/a2a/agents/{id}/...` (`1..=128` caracteres `[A-Za-z0-9._-]`, distinto de `.` y `..`). |
| `name` | string | Sí | — | Nombre visible en el catálogo. |
| `description` | string | Sí | — | Descripción en el catálogo. |
| `endpoint_url` | string | Sí | — | URL absoluta privada o de origen donde el agente sirve A2A. |
| `card_url` | string | Sí | — | URL absoluta de la agent card. El gateway la descarga al arrancar. |
| `tags` | array of strings | No | `[]` | Etiquetas del catálogo. |
| `ttl_seconds` | integer | No | sin caducidad | Segundos tras el arranque al cabo de los cuales el agente sale del catálogo. |
| `policy` | string | No | la política `default` | Nombre de la política de guardrails de `guardrails.toml` aplicada en `POST /a2a/agents/{id}`. |

```toml
[[a2a_agents]]
id = "invoice-agent"
name = "Invoice agent"
description = "Extracts line items from invoices"
endpoint_url = "http://invoice-svc.internal:8000/a2a"
card_url = "http://invoice-svc.internal:8000/.well-known/agent-card.json"
tags = ["finance"]
policy = "default"
```

Con `SYNAPSE_GUARDRAILS=required`, cualquier `policy` explícita debe existir en `guardrails.toml`
o el gateway se niega a arrancar; un `id` de agente no válido en `a2a.toml` también detiene el
arranque. Al arrancar, el gateway descarga la agent card de cada agente desde `card_url`, con un
tiempo de espera de 15 segundos. Los errores de conexión y las respuestas `5xx` y `429` se
reintentan dos veces con backoff. Un agente cuya `card_url` es inaccesible o no válida se registra
en el log y se omite, y el gateway arranca sin él; un `id` duplicado también se registra y se
omite. El registro y sus endpoints se describen en
[Registro de agentes A2A](./http-api.md#a2a-agent-registry).

## `mcp.toml` {#mcptoml}

Servidores upstream de herramientas MCP sobre Streamable HTTP que se registran en el registro MCP
del gateway al arrancar. Consulta [Registro MCP](../synapse-family/mcp/registration.md). Cada
servidor es una tabla `[[mcp_servers]]`:

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
|---|---|---|---|---|
| `name` | string | Sí | — | Identificador único del servidor usado en `/mcp/{name}` (`1..=128` bytes ASCII `[A-Za-z0-9._-]`, distinto de `.` y `..`). |
| `url` | string | Sí | — | Endpoint MCP Streamable HTTP upstream (`http://` o `https://` con host no vacío; sin userinfo, fragmento, espacios, caracteres de control ni barras invertidas). |
| `ttl_seconds` | integer | No | sin caducidad | Segundos tras el arranque al cabo de los cuales caduca el registro del servidor. |
| `policy` | string | No | la política `default` | Nombre de la política de guardrails de `guardrails.toml` aplicada en `/mcp/{name}` (`GuardLane::Mcp`). |
| `headers` | table | No | `{}` | Encabezados HTTP de salida inyectados en las conexiones MCP hacia el upstream, con soporte para expansión de credenciales `${ENV_VAR}` (`$${LITERAL}` para `${...}` literal). |

Con `SYNAPSE_GUARDRAILS=required`, cualquier `policy` explícita debe existir en `guardrails.toml`
o el gateway se niega a arrancar. Valores no válidos en `name`, `url` o `headers`, entradas `name`
duplicadas o referencias `${ENV_VAR}` no definidas o vacías en `headers` también detienen el
arranque de inmediato. Consulta [Gateway de herramientas MCP](./http-api.md#mcp-tool-gateway).

## `access_policy.toml` {#access_policytoml}

Reglas declarativas RBAC de mínimo privilegio y denegación por defecto para servidores/herramientas
MCP y agentes pares A2A (`Deny > Allow > Default-Deny` cuando está activa). Usa
`deny_unknown_fields`, de modo que las claves desconocidas detienen el arranque. Consulta
[Política de acceso (RBAC)](../configuration/access-policy.md).

### `[[rules]]` {#rules}

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
|---|---|---|---|---|
| `name` | string | No | — | Etiqueta legible de la regla usada en mensajes de error de validación. |
| `effect` | string | No | `"allow"` | `"allow"` o `"deny"`. Las reglas `"deny"` coincidentes prevalecen siempre sobre las `"allow"`. |
| `agents` | array of strings | No | cualquier cliente | Lista no vacía de patrones `"*"`, `"spiffe://<trust-domain>"` o `"spiffe://<trust-domain>/<path-glob>"` seguros por dominio de confianza evaluados frente a `ctx.agent_id` verificado. Omítela para aceptar cualquier cliente (se rechaza `[]`). |
| `tenants` | array of strings | No | cualquier tenant | Lista no vacía de globs (`*`) evaluados frente al tenant resuelto. Omítela para aceptar cualquier tenant (se rechaza `[]`). |
| `users` | array of strings | No | cualquier usuario | Lista no vacía de globs (`*`) evaluados frente a `ctx.user`. Omítela para aceptar cualquier usuario (se rechaza `[]`). |
| `scopes` | array of strings | No | cualquier scope | Lista no vacía de globs (`*`) evaluados frente a los scopes OAuth 2.0 verificados en `ctx.scopes`. Omítela para aceptar con independencia de scopes (se rechaza `[]`). |
| `mcp` | array of target tables | Al menos uno de `mcp` o `a2a_agents` | `[]` | Tablas objetivo `{ server = "<glob>", tools = ["<glob>", ...] }` (`server` y `tools` obligatorios y no vacíos). |
| `a2a_agents` | array of strings | Al menos uno de `mcp` o `a2a_agents` | `[]` | Globs no vacíos (`*`) de IDs de agente A2A. |

```toml title="config/access_policy.toml"
[[rules]]
name = "finance-read-erp"
effect = "allow"
agents = ["spiffe://prod.acme.internal/ns/finance/sa/*"]
tenants = ["acme"]
scopes = ["mcp:erp:read"]
mcp = [{ server = "erp", tools = ["get_*", "list_*"] }]
a2a_agents = ["invoice-agent"]

[[rules]]
name = "deny-destructive-tools"
effect = "deny"
mcp = [{ server = "*", tools = ["delete_*", "drop_*"] }]
```

## `extensions.toml` {#extensionstoml}

Llamadas síncronas de políticas externas (`webhook` JSON v1.0 y Envoy HTTP `ext_authz`) evaluadas en
las superficies de Modelos, MCP y A2A. Usa `deny_unknown_fields`, de modo que las claves
desconocidas detienen el arranque. Consulta
[Extensiones de servicio](../configuration/service-extensions.md).

### `[[extensions]]` {#extensions}

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
|---|---|---|---|---|
| `name` | string | Sí | — | Identificador único de la extensión (`1..=128` bytes ASCII `[A-Za-z0-9._-]`, distinto de `.` y `..`). |
| `mode` | string | No | `"webhook"` | `"webhook"` o `"envoy_http"`. |
| `url` | string | Sí | — | URL `http://` o `https://` de llamada (host no vacío, sin userinfo ni fragmento; redirecciones desactivadas). |
| `surfaces` | array of strings | Sí | — | Subconjunto no vacío de `["model", "mcp", "a2a"]`. |
| `timeout_ms` | integer | No | `1000` | Tiempo máximo por llamada en milisegundos (`1..=60000`). |
| `on_error` | string | No | `"deny"` | `"deny"` (`503` `extension_unavailable` / JSON-RPC `-32002`) o `"allow"` (continuar + aviso). |
| `allow_context_override` | boolean | No | `false` | Permite sobrescribir `tenant`, `workspace` y `user` en `RequestCtx` (`agent_id` y `scopes` nunca se modifican). |
| `forward_headers` | array of strings | No | `[]` | Lista blanca de encabezados entrantes reenviados a la extensión (rechaza `authorization`, `proxy-authorization`, `dpop`, `cookie`, `set-cookie` y encabezados hop-by-hop). |
| `headers` | table | No | `{}` | Encabezados HTTP de salida estáticos con expansión `${ENV_VAR}` (escape `$${LITERAL}`; redactados en `Debug`; rechaza encabezados reservados `x-synapse-*`, `x-forwarded-*` y `x-request-id`). |

```toml title="config/extensions.toml"
[[extensions]]
name = "opa-agent-policy"
mode = "webhook"
url = "https://opa.internal/v1/synapse"
surfaces = ["model", "mcp", "a2a"]
timeout_ms = 1000
on_error = "deny"
allow_context_override = false
headers = { Authorization = "Bearer ${OPA_TOKEN}" }
```

## `quotas.toml` {#quotastoml}

Límites declarativos de tasa, topes de concurrencia activa y cuotas móviles de gasto en USD en las
superficies de Modelos, MCP y A2A. Usa `deny_unknown_fields`, de modo que las claves desconocidas
detienen el arranque. Consulta
[Cuotas y limitación de tasa](../configuration/quotas-and-rate-limiting.md).

### `[[quotas]]` {#quotas}

Toda regla debe definir al menos un límite (`requests_per_minute`, `max_concurrent`,
`tokens_per_minute`, `hourly_usd`, `daily_usd` o `monthly_usd`).

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
|---|---|---|---|---|
| `name` | string | Sí | — | Identificador único de la regla en `quotas.toml` y CRDs `SynapseQuotaPolicy` (`1..=128` bytes ASCII `[A-Za-z0-9._-]`, distinto de `.` y `..`). |
| `scope_by` | string | No | `"tenant"` | `"tenant"`, `"agent"`, `"user"` o `"global"` (alias camelCase `scopeBy`). |
| `surfaces` | array of strings | No | `["model", "mcp", "a2a"]` | Subconjunto no vacío de `["model", "mcp", "a2a"]`. |
| `tenants` | array of strings | No | cualquier tenant | Lista no vacía de `"*"` o IDs exactos de tenant (se rechaza `[]`). |
| `agents` | array of strings | No | cualquier cliente | Lista no vacía de patrones `"*"`, `"spiffe://<trust-domain>"` o `"spiffe://<trust-domain>/<path-glob>"` seguros por dominio de confianza comparados con `ctx.agent_id` verificado (se rechaza `[]`). |
| `users` | array of strings | No | cualquier usuario | Lista no vacía de `"*"` o IDs exactos de usuario (se rechaza `[]`). |
| `routes` | array of strings | No | cualquier ruta (salvo que exista otro filtro de destino) | Lista no vacía de `"*"`, nombres exactos de ruta/modelo o globs `"<prefijo>*"` en `surface = "model"` (se rechaza `[]`). |
| `mcp_servers` | array of strings | No | cualquier servidor (salvo que exista otro filtro de destino) | Lista no vacía de `"*"`, nombres exactos de servidor o globs `"<prefijo>*"` en `surface = "mcp"` (alias camelCase `mcpServers`; se rechaza `[]`). |
| `a2a_agents` | array of strings | No | cualquier agente (salvo que exista otro filtro de destino) | Lista no vacía de `"*"`, IDs exactos de agente o globs `"<prefijo>*"` en `surface = "a2a"` (alias camelCase `a2aAgents`; se rechaza `[]`). |
| `requests_per_minute` | integer | No | — | Tasa sostenida de recarga de peticiones por minuto (`>= 1`; alias `requestsPerMinute`). |
| `burst_requests` | integer | No | `requests_per_minute` | Techo de ráfaga del token bucket de peticiones (`>= 1`, requiere `requests_per_minute`; alias `burstRequests`). |
| `max_concurrent` | integer | No | — | Máximo de peticiones o streams simultáneos en curso (`>= 1`; alias `maxConcurrent`). |
| `tokens_per_minute` | integer | No | — | Tasa sostenida de recarga de tokens por minuto en `surface = "model"` (`>= 1`; alias `tokensPerMinute`). |
| `burst_tokens` | integer | No | `tokens_per_minute` | Techo de ráfaga del token bucket de tokens (`>= 1`, requiere `tokens_per_minute`; alias `burstTokens`). |
| `hourly_usd` | float | No | — | Techo móvil de gasto en USD de 1 hora (`> 0.0`, finito; alias `hourlyUsd`). |
| `daily_usd` | float | No | — | Techo móvil de gasto en USD de 24 horas (`> 0.0`, finito; alias `dailyUsd`). |
| `monthly_usd` | float | No | — | Techo móvil de gasto en USD de 30 días (`> 0.0`, finito; alias `monthlyUsd`). |

```toml title="config/quotas.toml"
[[quotas]]
name = "tenant-standard"
scope_by = "tenant"
surfaces = ["model", "mcp", "a2a"]
tenants = ["*"]
requests_per_minute = 120
burst_requests = 150
max_concurrent = 16
tokens_per_minute = 200000
burst_tokens = 250000
hourly_usd = 10.0
daily_usd = 100.0
monthly_usd = 1500.0
```
