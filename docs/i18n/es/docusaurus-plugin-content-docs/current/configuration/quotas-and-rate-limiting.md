---
sidebar_position: 8
title: Cuotas y limitación de tasa
description: Referencia de quotas.toml — límites de tasa por tenant, por agente SPIFFE, por usuario y globales, guardas de concurrencia, presupuestos móviles en USD y sincronización de gasto en flota con Postgres en las superficies de Modelos, MCP y A2A.
---

`quotas.toml` configura de forma declarativa y recargable en caliente **límites de tasa, guardas de concurrencia activa y presupuestos móviles de gasto en USD** en las superficies de **Modelos**, **MCP** y **A2A** de `synapse-gateway`. Las reglas pueden particionar los presupuestos por tenant, por carga de trabajo SPIFFE atestiguada criptográficamente (`agent_id`), por usuario final o globalmente en todo el gateway, y también pueden gestionarse como recursos personalizados [`SynapseQuotaPolicy`](../deployment/kubernetes-and-hot-reload.md#synapsequotapolicy) (`squota`) de Kubernetes.

El gateway carga las reglas desde `SYNAPSE_QUOTAS_PATH` (por defecto `config/quotas.toml`) al arrancar según `SYNAPSE_QUOTAS_MODE` (por defecto `optional`). `quotas.toml` usa `deny_unknown_fields`, por lo que las claves desconocidas, los nombres de regla duplicados, los límites a cero o los patrones SPIFFE mal formados detienen el arranque de inmediato (o rechazan una recarga en caliente candidata con `422 Unprocessable Entity` manteniendo activa la instantánea en curso).

## Modos de arranque y variables de entorno {#startup-modes}

| Variable | Valor por defecto | Descripción |
| --- | --- | --- |
| `SYNAPSE_QUOTAS_PATH` | `config/quotas.toml` | Ruta al archivo TOML declarativo `[[quotas]]` (sondeado automáticamente cuando `SYNAPSE_CONFIG_WATCH=true`). |
| `SYNAPSE_QUOTAS_MODE` | `optional` | Modo de carga: `disabled`, `optional` o `required`. Los valores desconocidos detienen el arranque. |
| `SYNAPSE_QUOTA_SYNC_SECS` | `10` | Intervalo en segundos de sincronización en segundo plano del gasto de la flota en Postgres (`0` desactiva la sincronización; rango válido `0..=3600` cuando el destino `postgres` del registro está activo). |

`SYNAPSE_QUOTAS_MODE` controla cómo carga el gateway `SYNAPSE_QUOTAS_PATH` y los CRDs `SynapseQuotaPolicy`:

| Modo | Ni archivo ni CRD presentes | Archivo o CRD presente | Enlace simbólico roto / directorio / error de permisos |
| --- | --- | --- | --- |
| `disabled` | Permitido (`QuotaPolicy::noop()`) | Se ignora (`QuotaPolicy::noop()`) | Permitido (no se lee el archivo) |
| `optional` *(por defecto)* | Registra `info` y arranca sin límites de tasa ni cuotas | Se analiza, valida y aplica; se niega a arrancar ante errores de sintaxis o validación | **Falla en cerrado al arrancar / recargar** |
| `required` | **Se niega a arrancar / recargar** | Se analiza, valida y aplica; se niega a arrancar ante errores de sintaxis o validación | **Falla en cerrado al arrancar / recargar** |

## Orden de ejecución en la tubería {#pipeline-execution-order}

La admisión de cuotas se ejecuta **después** de la autenticación de entrada, el RBAC estático y las Extensiones de Servicio externas —de modo que cualquier enriquecimiento de `tenant` o `user` aplicado por una extensión con `allow_context_override = true` se respeta— y **antes** de los guardrails o las llamadas upstream:

```text
Petición entrante HTTP / JSON-RPC
  │
  ▼
1. GatewayAuth (SPIFFE mTLS / DPoP RFC 9449 / JWTs OIDC)
  │   Rellena RequestCtx verificado (tenant, workspace, user, agent_id, scopes)
  ▼
2. AccessPolicy (`config/access_policy.toml`, en superficies MCP y A2A)
  │   Aplica reglas Deny > Allow > Default-Deny
  ▼
3. ExtensionChain (`config/extensions.toml`, según `surfaces`)
  │   Ejecuta llamadas síncronas webhook / envoy_http; enriquece tenant / user
  ▼
4. QuotaTracker::acquire (`config/quotas.toml` + `SynapseQuotaPolicy`)
  │   • Comprobación atómica en dos pasadas sobre todas las reglas coincidentes (concurrencia, USD, RPM, TPM)
  │   • Devuelve un QuotaLease RAII (mantiene el slot `in_flight` hasta completar o soltar)
  ▼
5. GuardEngine (`config/guardrails.toml`: escáneres → clasificador Jev → Model Armor)
  │
  ▼
6. Proveedor upstream / servidor MCP / agente A2A → QuotaLease::record_usage + Registro de costes
```

## Esquema de configuración {#configuration-schema}

```toml title="config/quotas.toml"
# Techo de seguridad global en todas las superficies
[[quotas]]
name = "gateway-global-ceiling"
scope_by = "global"
surfaces = ["model", "mcp", "a2a"]
requests_per_minute = 3000
burst_requests = 3600
max_concurrent = 256
daily_usd = 2500.0
monthly_usd = 50000.0

# Límite por tenant de tasa, tokens, concurrencia y presupuesto móvil en USD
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

# Tope más estricto de tokens y gasto en rutas de razonamiento frontera
[[quotas]]
name = "frontier-model-cap"
scope_by = "tenant"
surfaces = ["model"]
routes = ["gemini-pro*", "reasoning"]
requests_per_minute = 30
max_concurrent = 4
tokens_per_minute = 60000
daily_usd = 25.0

# Límites de llamadas a herramientas y agentes pares por carga de trabajo SPIFFE
[[quotas]]
name = "finance-agent-tools"
scope_by = "agent"
surfaces = ["mcp", "a2a"]
agents = ["spiffe://prod.acme.internal/ns/finance/sa/*"]
mcp_servers = ["erp*"]
a2a_agents = ["invoice-*"]
requests_per_minute = 60
burst_requests = 90
max_concurrent = 8
```

### Claves de `[[quotas]]` {#quotas-keys}

Cada regla usa `deny_unknown_fields` (y acepta alias en camelCase como `scopeBy`, `mcpServers`, `a2aAgents`, `requestsPerMinute`, `burstRequests`, `maxConcurrent`, `tokensPerMinute`, `burstTokens`, `hourlyUsd`, `dailyUsd` y `monthlyUsd` para mantener paridad con los manifiestos `SynapseQuotaPolicy` de Kubernetes). Toda regla debe configurar **al menos un** límite (`requests_per_minute`, `max_concurrent`, `tokens_per_minute`, `hourly_usd`, `daily_usd` o `monthly_usd`).

| Clave | Tipo | Obligatoria | Por defecto | Descripción |
| --- | --- | --- | --- | --- |
| `name` | string | Sí | — | Identificador único de la regla en `quotas.toml` y CRDs `SynapseQuotaPolicy` (`1..=128` bytes ASCII `[A-Za-z0-9._-]`, distinto de `.` y `..`). Se informa en `x-synapse-quota-policy` y `synapse_quota_decisions_total`. |
| `scope_by` | string | No | `"tenant"` | Clave de particionado de buckets: `"tenant"`, `"agent"`, `"user"` o `"global"`. |
| `surfaces` | array of strings | No | `["model", "mcp", "a2a"]` | Subconjunto no vacío de `["model", "mcp", "a2a"]`. |
| `tenants` | array of strings | No | cualquier tenant | Lista no vacía de `"*"` o IDs exactos de tenant comparados con el tenant resuelto (se rechaza `[]`). |
| `agents` | array of strings | No | cualquier cliente | Lista no vacía de patrones `"*"`, `"spiffe://<trust-domain>"` o `"spiffe://<trust-domain>/<path-glob>"` seguros por dominio de confianza comparados con `ctx.agent_id` verificado (se rechaza `[]`). |
| `users` | array of strings | No | cualquier usuario | Lista no vacía de `"*"` o IDs exactos de usuario comparados con `ctx.user` (se rechaza `[]`). |
| `routes` | array of strings | No | cualquier ruta (salvo que exista otro filtro de destino) | Lista no vacía de `"*"`, nombres exactos de alias/modelo o globs `"<prefijo>*"` evaluados en `surface = "model"` (se rechaza `[]`). |
| `mcp_servers` | array of strings | No | cualquier servidor (salvo que exista otro filtro de destino) | Lista no vacía de `"*"`, nombres exactos de servidor o globs `"<prefijo>*"` evaluados en `surface = "mcp"` (se rechaza `[]`). |
| `a2a_agents` | array of strings | No | cualquier agente (salvo que exista otro filtro de destino) | Lista no vacía de `"*"`, IDs exactos de agente o globs `"<prefijo>*"` evaluados en `surface = "a2a"` (se rechaza `[]`). |
| `requests_per_minute` | integer | No | — | Tasa sostenida de recarga de peticiones por minuto (`>= 1`). |
| `burst_requests` | integer | No | `requests_per_minute` | Capacidad máxima de ráfaga del token bucket de peticiones (`>= 1`; requiere `requests_per_minute`). |
| `max_concurrent` | integer | No | — | Número máximo de peticiones o streams activos simultáneos (`>= 1`). |
| `tokens_per_minute` | integer | No | — | Tasa sostenida de recarga de tokens por minuto (`>= 1`; aplicada en `surface = "model"`). |
| `burst_tokens` | integer | No | `tokens_per_minute` | Capacidad máxima de ráfaga del token bucket de tokens (`>= 1`; requiere `tokens_per_minute`). |
| `hourly_usd` | float | No | — | Techo móvil de gasto en USD de 1 hora (`3,600s`, `> 0.0`, finito). |
| `daily_usd` | float | No | — | Techo móvil de gasto en USD de 24 horas (`86,400s`, `> 0.0`, finito). |
| `monthly_usd` | float | No | — | Techo móvil de gasto en USD de 30 días (`2,592,000s`, `> 0.0`, finito). |

## Selectores y particionado dinámico {#matchers-and-partitioning}

### Coincidencia de principales y destinos {#principal-and-target-matching}

- **Los selectores de principal (`tenants`, `agents`, `users`) se combinan con AND lógico.** Omitir un selector acepta cualquier cliente en ese atributo. Definir `agents = ["spiffe://prod.acme.internal/*"]` solo coincide con peticiones que portan un `agent_id` SPIFFE verificado en ese dominio de confianza; las peticiones no autenticadas sin `agent_id` no coinciden con esa regla.
- **Los selectores de destino (`routes`, `mcp_servers`, `a2a_agents`) se evalúan por superficie:**
  - `routes` se compara con el alias de ruta de chat, alias de embeddings, ruta de arnés UHP o `{model}` del passthrough de Gemini (el passthrough Jev `/typesafe/v1/systemone` no tiene alias de ruta y solo coincide cuando `routes` se omite o contiene `"*"`).
  - `mcp_servers` se compara con `/mcp/{server}` (`GET /mcp/servers` no apunta a un único servidor y solo coincide cuando `mcp_servers` se omite o contiene `"*"`).
  - `a2a_agents` se compara con `/a2a/agents/{id}` (`GET /.well-known/a2a-agent-catalog.json` solo coincide cuando `a2a_agents` se omite o contiene `"*"`).
  - Cuando una regla define uno o más filtros de destino específicos (distintos de `"*"`) —por ejemplo `routes = ["gemini-pro*"]` omitiendo `mcp_servers`—, las superficies sin filtro explícito de destino **no** coinciden con esa regla.

### Particionado por ámbito (`scope_by`) {#scope-partitioning}

`QuotaTracker` mantiene hasta `16,384` buckets vivos (`MAX_QUOTA_BUCKETS`, expulsando primero el bucket inactivo `in_flight == 0` menos usado recientemente) indexados por `(rule_name, scope_by, partition)`:

| `scope_by` | Clave de partición | Comportamiento cuando falta el atributo |
| --- | --- | --- |
| `"tenant"` *(por defecto)* | Tenant resuelto (`ctx.tenant`, o `SYNAPSE_DEFAULT_TENANT` / `"unattributed"`) | Siempre no vacío |
| `"agent"` | `ctx.agent_id` verificado (`spiffe://...` o `act.sub` de RFC 8693) | Se agrupa bajo `"_anonymous"` (cuando el selector `agents` de la regla se omite o es `"*"`) |
| `"user"` | `ctx.user` (`sub` verificado del token o `x-synapse-user`) | Se agrupa bajo `"_anonymous"` (cuando el selector `users` de la regla se omite o es `"*"`) |
| `"global"` | `"_global"` | Compartido por todas las peticiones que coinciden con la regla |

## Límites aplicables y recarga en caliente {#limits-and-hot-reload}

### Seis dimensiones aplicables {#six-enforceable-dimensions}

1. **Peticiones por minuto (`requests_per_minute` + `burst_requests`)**: token bucket continuo inicializado en `burst_requests` que se recarga a razón de `requests_per_minute / 60.0` peticiones por segundo. Cada petición admitida consume `1.0` token.
2. **Concurrencia activa (`max_concurrent`)**: guarda RAII `QuotaLease` incrementada en la admisión y decrementada en `Drop`. En respuestas con streaming (`POST /v1/chat/completions` SSE, passthrough SSE de Gemini/Jev, `/v1/responses` UHP y `POST /a2a/agents/{id}` en streaming), el lease permanece unido al stream hasta entregar el último fragmento o desconectarse el cliente, evitando fugas de slots de concurrencia.
3. **Tokens por minuto (`tokens_per_minute` + `burst_tokens`)**: token bucket continuo aplicado en `surface = "model"`. Antes de invocar al proveedor upstream, Synapse estima los tokens del prompt a partir de la carga JSON serializada (`>= 1` en chat, embeddings, UHP y passthrough de Gemini; `0` en passthrough de Jev), comprueba que el saldo disponible sea `> 0` y `>= min(estimated_input_tokens, burst_tokens)`, y reserva `estimated_input_tokens`. Al finalizar la ejecución, `QuotaLease::record_usage` reconcilia la reserva frente al total real `input_tokens + output_tokens` (incluidos los tokens de clasificadores de guardrails o decisiones Jev acumulados mediante `accrue_usage`). Las respuestas grandes pueden llevar el saldo a negativo para que las peticiones siguientes esperen de forma natural a la recarga; si la petición aborta antes de devengar uso, los tokens reservados se reembolsan al soltar el lease.
4. **Presupuestos móviles en USD (`hourly_usd`, `daily_usd`, `monthly_usd`)**: contabilizados en memoria mediante tres anillos móviles de 60 ranuras (`1h` = 60 × `60s`, `24h` = 60 × `1,440s`, `30d` = 60 × `43,200s`) calculados con `pricing.toml` (`cost_usd`). `Retry-After` indica los segundos exactos hasta que expiren suficientes ranuras antiguas para situar el gasto por debajo del techo (mínimo `1` segundo).

### Evaluación atómica multirregla {#multi-rule-evaluation}

Una misma petición puede coincidir con varias reglas a la vez (por ejemplo `gateway-global-ceiling`, `tenant-standard` y `frontier-model-cap`). `QuotaTracker::acquire` evalúa todas las reglas coincidentes en **dos pasadas bajo un único cerrojo**:

1. **Pasada en seco (dry-run)**: verifica `max_concurrent`, `hourly_usd`, `daily_usd`, `monthly_usd`, `requests_per_minute` y `tokens_per_minute` en cada regla coincidente según su orden de declaración. Si cualquier regla está agotada, la admisión falla de inmediato y **ningún** bucket hermano sufre cargos.
2. **Pasada de confirmación (commit)**: descuenta `1.0` token de petición y `estimated_input_tokens` e incrementa `in_flight` en todos los buckets coincidentes.

### Recarga en caliente sin reinicio de contadores {#zero-reset-hot-reload}

Las reglas compiladas en `QuotaPolicy` viven dentro de `GatewaySnapshot`, mientras que los token buckets vivos, los contadores `in_flight` y los anillos móviles en USD viven en el `QuotaTracker` de ciclo de vida de proceso en `Gateway`. Al recargar en caliente `quotas.toml` o actualizar un CRD `SynapseQuotaPolicy` (`POST /internal/reload`, `SIGHUP`, `SYNAPSE_CONFIG_WATCH=true` o `SYNAPSE_K8S_WATCH=true`):

- Elevar un techo `daily_usd`, `requests_per_minute` o `max_concurrent` desbloquea de inmediato a los clientes limitados **conservando** el gasto acumulado y la concurrencia activa.
- Reducir `burst_requests` o `burst_tokens` acota el saldo disponible al nuevo techo en el siguiente acceso sin reiniciar el gasto consumido.

## Sincronización de gasto en flota multirréplica (`PostgresLedger`) {#postgres-fleet-spend-sync}

Los límites de tasa (`requests_per_minute`, `tokens_per_minute`) y `max_concurrent` se aplican localmente en memoria por réplica del gateway (`O(1)`, sin saltos de red en la ruta crítica). En despliegues multirréplica que comparten un **registro de costes en Postgres** (`SYNAPSE_LEDGER_BACKENDS=postgres`, feature de Cargo `ledger-postgres`), `synapse-gateway` sincroniza automáticamente los totales móviles `hourly_usd`, `daily_usd` y `monthly_usd` en toda la flota:

1. Cada `SYNAPSE_QUOTA_SYNC_SECS` segundos (por defecto `10`; define `SYNAPSE_QUOTA_SYNC_SECS=0` para desactivarlo), `spawn_quota_sync` toma una instantánea del gasto acumulado local por `(scope, partition)` (`baseline`) y consulta `PostgresLedger` (`SpendSource::fetch_window_spend`) sobre `usage_events` (`idx_usage_events_ts_tenant`) para las últimas `1h`, `24h` y `30d` agrupando globalmente, por `tenant`, por `agent_id` y por `user_id`.
2. Entre ciclos de sincronización, las peticiones locales siguen registrando gasto al instante. En el momento de admisión, el gasto móvil efectivo se calcula sin doble contabilización:
   ```text
   effective_spend = max(remote_window_spend + max(current_cumulative - baseline_cumulative, 0), local_ring_spend)
   ```
3. Las reglas de ámbito completo que incluyen `model` sin filtros específicos de destino (`routes`, `mcp_servers`, `a2a_agents`) ni restricción de principales ortogonales utilizan este agregado de toda la flota; las reglas acotadas a rutas concretas (como `routes = ["gemini-pro*"]`) utilizan el anillo móvil local exacto de esa regla.

## Respuestas de error en el protocolo {#error-responses}

Cuando una regla rechaza una petición, `synapse-gateway` responde en el formato nativo de cada superficie e incluye los encabezados `Retry-After: <segundos>` (`>= 1`) y `x-synapse-quota-policy: <nombre-regla>` en las respuestas HTTP:

| Superficie | Endpoint(s) | Estado y encabezados | Cuerpo de error |
| --- | --- | --- | --- |
| **Modelos (OpenAI / UHP / Jev)** | `/v1/chat/completions`, `/v1/responses`, `/v1/embeddings`, `/typesafe/v1/systemone` | `429 Too Many Requests`, `Retry-After`, `x-synapse-quota-policy` | JSON OpenAI: `error.type` y `error.code` valen `"rate_limit_exceeded"` (`rpm`, `tpm`, `concurrent`) o `"insufficient_quota"` (`hourly_usd`, `daily_usd`, `monthly_usd`). |
| **Modelos (passthrough de Gemini)** | `/v1beta\|v1\|google/models/{model}:{action}` | `429 Too Many Requests`, `Retry-After`, `x-synapse-quota-policy` | JSON Google: `error.code = 429`, `error.status = "RESOURCE_EXHAUSTED"`, con `reason` (`"RATE_LIMIT_EXCEEDED"` o `"INSUFFICIENT_QUOTA"`) y `metadata` (`policy`, `dimension`, `retry_after_secs`) en `google.rpc.ErrorInfo`. |
| **MCP** | `GET /mcp/servers`, `/mcp/{server}` (`tools/list`, `tools/call`) | `GET /mcp/servers`: `429`, `Retry-After`, `x-synapse-quota-policy` | `tools/list` y `tools/call`: error JSON-RPC de MCP `-32004` (`"quota exceeded: ..."`). Las llamadas `tools/call` rechazadas también escriben una fila `mcp_call` en el registro con `status = "rate_limited"`. |
| **A2A** | Descubrimiento (`GET`/`HEAD`) y `POST /a2a/agents/{id}` | `429 Too Many Requests`, `Retry-After`, `x-synapse-quota-policy` | `POST /a2a/agents/{id}` devuelve el error JSON-RPC 2.0 `-32004` (`"quota exceeded: ..."`) y escribe una fila `a2a_call` en el registro con `status = "rate_limited"`. |

Ejemplo `429` compatible con OpenAI cuando se agota un presupuesto diario móvil en USD:

```http
HTTP/1.1 429 Too Many Requests
Retry-After: 840
x-synapse-quota-policy: tenant-standard
Content-Type: application/json

{
  "error": {
    "type": "insufficient_quota",
    "message": "quota exceeded on policy 'tenant-standard': daily USD budget ($100.0000) exhausted",
    "code": "insufficient_quota"
  }
}
```

## Métricas {#metrics}

Consulta el [Catálogo de métricas](../reference/metrics-catalogue.md#rate-limiting-and-quotas) para ver el detalle completo de etiquetas:

- `synapse_quota_decisions_total{policy, surface, dimension, outcome}`: se incrementa en cada evaluación de cuotas activa (`policy = "_all"`, `dimension = "ok"`, `outcome = "allowed"` cuando se admite; `policy = "<regla>"`, `dimension = "rpm" | "tpm" | "concurrent" | "hourly_usd" | "daily_usd" | "monthly_usd"`, `outcome = "rejected"` cuando se limita).
- `synapse_quota_sync_total{outcome}`: intentos de sincronización en segundo plano con `SpendSource` en Postgres (`"ok"` o `"error"`).
- `synapse_mcp_requests_total` y `synapse_a2a_requests_total` registran `outcome = "rate_limited"` cuando se limitan llamadas MCP o A2A.
