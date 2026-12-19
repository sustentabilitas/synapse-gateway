---
sidebar_position: 3
title: Kubernetes y recarga en caliente
description: Recarga atómica de configuración sin tiempo de inactividad, CRDs declarativos de Kubernetes (synapse.sustentabilitas.io/v1alpha1) y drenaje ordenado de conexiones y del registro de costes con SIGTERM.
---

`synapse-gateway` incluye recarga atómica de configuración en caliente sin tiempo de inactividad, un
controlador Watch integrado para CustomResourceDefinitions (CRDs) de Kubernetes
(`synapse.sustentabilitas.io/v1alpha1`), y drenaje ordenado de conexiones y del registro de costes al
recibir `SIGTERM` o `SIGINT`, sin necesidad de sidecars ni operadores externos.

## Recarga atómica sin tiempo de inactividad {#zero-downtime-atomic-hot-reload}

Cada petición que entra en el gateway clona un único `Arc<GatewaySnapshot>` desde un
`parking_lot::RwLock<Arc<GatewaySnapshot>>` (sin mantener ningún cerrojo a través de `.await`)
durante toda la vida de esa petición. Cuando se ejecuta una recarga, `ReloadCoordinator`
analiza, fusiona y valida de forma cruzada una instantánea candidata completa fuera de la ruta
crítica antes de confirmarla:

- **Recargado atómicamente (`GatewaySnapshot`)**: rutas de chat y de embeddings (`routes.toml`),
  precios de tokens (`pricing.toml`), políticas de guardrails y escáneres compilados
  (`guardrails.toml`), rutas 2D de arneses UHP (`harnesses.toml`), tipos de tarea de IA
  (`ai_task_types.toml`), RBAC declarativo (`access_policy.toml`), extensiones de servicio externas
  (`extensions.toml`), límites de tasa y cuotas móviles en USD (`quotas.toml`), servidores
  declarativos de herramientas MCP (`mcp.toml`) y agentes pares A2A declarativos (`a2a.toml`).
- **Conservado entre recargas**:
  - **Peticiones y streams en curso**: los chat completions SSE activos, los streams passthrough de
    Gemini/Jev, las llamadas a herramientas MCP, los streams A2A y las sesiones UHP fijadas terminan
    con la revisión de instantánea con la que empezaron.
  - **Buckets de cuotas vivos y gasto móvil (`QuotaTracker`)**: los saldos de token buckets, los
    leases de concurrencia `in_flight` activos y los anillos móviles de 60 ranuras en USD residen en
    un rastreador de ciclo de vida de proceso en `Gateway` fuera de `GatewaySnapshot`, por lo que
    elevar o reducir límites mediante recarga en caliente surte efecto de inmediato sin reiniciar el
    uso consumido.
  - **Circuit breakers y clientes de proveedor**: `Catalog::rebuild_preserving` reutiliza las
    instancias de proveedor existentes y el estado de los circuit breakers por proveedor
    (las ventanas abiertas o semiabiertas nunca se reinician al recargar la configuración).
  - **Registros dinámicos de administración**: los agentes A2A y los servidores MCP llevan
    `RegistrationSource::Runtime` cuando se registran mediante `/internal/a2a/agents` o
    `/internal/mcp/servers`, y `RegistrationSource::Declarative` cuando provienen de archivos TOML o
    CRDs de Kubernetes. `reconcile_declarative` añade, actualiza y poda las entradas declarativas
    bajo un único cerrojo de escritura sin expulsar los registros creados en tiempo de ejecución.
- **Reversión todo o nada**: si cualquier archivo o CRD falla al analizarse, al expandir variables
  `${ENV_VAR}` en encabezados, al validar proveedores, al obtener agent cards semilla de A2A o en las
  comprobaciones cruzadas de `SYNAPSE_GUARDRAILS=required`, la candidata se descarta, la revisión
  activa sigue sirviendo tráfico sin cambios y se incrementa
  `synapse_config_reloads_total{outcome="error"}`.

:::note Ajustes exclusivos de arranque
Las direcciones de escucha (`SYNAPSE_ADDR`, `SYNAPSE_ADMIN_ADDR`, `SYNAPSE_METRICS_ADDR`), las
conexiones a destinos del registro de costes (`SYNAPSE_LEDGER_*`) y los ajustes de autenticación de
entrada/STS (`SYNAPSE_AUTH_MODE`, `SYNAPSE_OIDC_*`, `SYNAPSE_STS_*`) se inicializan una sola vez al
arrancar el proceso y requieren reiniciar para cambiarlos (los SVIDs X.509 de SPIFFE y los paquetes
CA bajo `SYNAPSE_SPIFFE_DIR` ya rotan automáticamente cada 30 segundos).
:::

### Disparadores de recarga {#reload-triggers}

Los cuatro disparadores se serializan a través del mismo mutex del coordinador y actualizan
[`synapse_config_revision`](../reference/metrics-catalogue.md#configuration-hot-reload):

1. **API HTTP de administración (`trigger="http"`)**: `POST /internal/reload` en `SYNAPSE_ADMIN_ADDR`
   (por defecto `127.0.0.1:8081`) valida e intercambia la instantánea candidata de forma síncrona,
   devolviendo `200 OK` con un resumen JSON `ReloadSummary` o `422 Unprocessable Entity` con el error
   de validación y la `revision` activa si se revierte. `GET /internal/reload/status` devuelve el
   `ReloadSummary` activo (incluido `last_error` si el último intento de recarga falló). Consulta
   [Recarga de configuración en caliente](../reference/http-api.md#configuration-hot-reload).
2. **`SIGHUP` (`trigger="sighup"`)**: en sistemas Unix, `kill -HUP <pid>` lanza una recarga
   asíncrona.
3. **Vigilante de huella de ConfigMaps y archivos (`trigger="watch"`)**: define
   `SYNAPSE_CONFIG_WATCH=true` (intervalo de sondeo `SYNAPSE_CONFIG_WATCH_INTERVAL_SECS`, por defecto
   `5`, mínimo `1`). En cada ciclo, el gateway calcula una huella determinista del contenido de las
   diez rutas de configuración siguiendo enlaces simbólicos, de modo que los intercambios atómicos
   del enlace `..data` en ConfigMaps de Kubernetes disparan una única recarga agrupada en cuanto
   kubelet actualiza el volumen.
4. **Watch de CRDs de Kubernetes (`trigger="k8s"`)**: define `SYNAPSE_K8S_WATCH=true` para observar
   recursos personalizados `synapse.sustentabilitas.io/v1alpha1` directamente contra el servidor de
   API de Kubernetes con una ventana de agrupación (`debounce`) de `200ms` entre recursos.

```bash
# Lanzar una recarga inmediata y consultar la revisión activa
curl -s -X POST http://127.0.0.1:8081/internal/reload | jq .
curl -s http://127.0.0.1:8081/internal/reload/status | jq .
```

```json
{
  "status": "reloaded",
  "revision": 2,
  "loaded_at": "2026-12-18T10:30:00Z",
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

## Controlador de CRDs de Kubernetes {#kubernetes-crd-controller}

Cuando `SYNAPSE_K8S_WATCH=true`, `synapse-gateway` ejecuta en el propio proceso un controlador REST
+ watch NDJSON fragmentado (`reqwest` + `rustls`, límite de `4 MiB` por línea, recuperación
automática con relistado ante `410 Gone` y backoff exponencial acotado) para seis CRDs con ámbito
de namespace en el grupo `synapse.sustentabilitas.io/v1alpha1`.

### Instalar los CRDs y el RBAC {#install-crds-and-rbac}

Aplica los esquemas de CRDs y los manifiestos RBAC de mínimo privilegio (`get`/`list`/`watch`)
incluidos en `deploy/kubernetes/`:

```bash
kubectl apply -f deploy/kubernetes/crds/synapse-crds.yaml
kubectl apply -f deploy/kubernetes/rbac.yaml
```

`deploy/kubernetes/rbac.yaml` contiene dos secciones:

- **Watch de un solo namespace (Sección 1)**: `ServiceAccount`, `Role` y `RoleBinding` con permisos
  `get`, `list` y `watch` sobre los seis recursos CRD de Synapse en un único namespace (el modo por
  defecto cuando `SYNAPSE_K8S_NAMESPACE` no está definida o nombra un namespace concreto).
- **Watch en todo el clúster (Sección 2)**: `ClusterRole` y `ClusterRoleBinding`, necesarios solo
  cuando `SYNAPSE_K8S_NAMESPACE=*`. Omite la Sección 2 en despliegues acotados a un namespace.

### Variables de entorno del controlador {#controller-environment-variables}

| Variable | Valor por defecto | Descripción |
|---|---|---|
| `SYNAPSE_K8S_WATCH` | `false` | Ponla a `true` (o `1`) para ejecutar una sincronización inicial bloqueante de CRDs antes de abrir los listeners e iniciar los bucles watch en segundo plano para los seis CRDs. Cuando está activa, los archivos base `routes.toml` y `pricing.toml` pasan a ser opcionales para poder operar el gateway únicamente desde CRDs. |
| `SYNAPSE_K8S_NAMESPACE` | Namespace del ServiceAccount o `"default"` | Namespace a observar. Si no se define, lee `/var/run/secrets/kubernetes.io/serviceaccount/namespace` (recurriendo a `"default"`). Define `*` para observar todos los namespaces del clúster. |
| `SYNAPSE_K8S_TOKEN_PATH` | `/var/run/secrets/kubernetes.io/serviceaccount/token` | Archivo de token Bearer releído del disco antes de cada petición list/watch para soportar sin reinicios la rotación de tokens proyectados de ServiceAccount por kubelet. |
| `SYNAPSE_K8S_CA_PATH` | `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt` | Paquete CA PEM que verifica el certificado TLS del servidor de API de Kubernetes (opcional cuando `SYNAPSE_K8S_API_URL` usa `http://` en entornos de prueba locales). |
| `SYNAPSE_K8S_API_URL` | `https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT` | URL `http://` o `https://` explícita opcional del servidor de API (sin userinfo, query ni fragmento). |

### Reglas de precedencia y conflictos {#precedence-and-conflict-rules}

Al arrancar y en cada recarga, `K8sResourceStore` construye un `ConfigOverlay` que se fusiona sobre
los archivos TOML montados:

1. **Superposición por clave (`CRD > TOML`)**:
   - `SynapseRoute` (`spec.alias`, por defecto `metadata.name`) sustituye una ruta de chat
     `[routes."<alias>"]` o de embeddings `[embeddings."<alias>"]` coincidente en `routes.toml`.
     Definir `spec.aiTaskType` en una ruta de chat también sustituye la asignación de ese alias en
     `ai_task_types.toml`.
   - `SynapseGuardrailPolicy` (`spec.policy`, por defecto `metadata.name`) sustituye
     `[guardrails.<policy>]` en `guardrails.toml`.
   - `SynapseMcpServer` (`spec.name`, por defecto `metadata.name`) sustituye un `name` coincidente en
     `mcp.toml` (con expansión `${ENV_VAR}` en `spec.headers` y redacción de secretos en errores).
   - `SynapseA2aAgent` (`spec.id`, por defecto `metadata.name`) sustituye un `id` coincidente en
     `a2a.toml`.
2. **Composición determinista de RBAC y cuotas (`SynapseAccessPolicy`, `SynapseQuotaPolicy`)**:
   - Primero se cargan las reglas de `access_policy.toml`, seguidas de `spec.rules` de cada
     `SynapseAccessPolicy` en caché ordenadas de forma determinista por
     `(metadata.namespace, metadata.name)`. Como RBAC evalúa `Deny > Allow > Default-Deny`, las
     reglas explícitas `effect: deny` prevalecen siempre.
   - La presencia de **cualquier** recurso `SynapseAccessPolicy` (incluso con `spec: { rules: [] }`)
     activa el modo estricto de denegación por defecto salvo con
     `SYNAPSE_ACCESS_POLICY_MODE=disabled`.
   - Primero se cargan las reglas de `quotas.toml`, seguidas de `spec.rules` de cada
     `SynapseQuotaPolicy` en caché ordenadas de forma determinista por
     `(metadata.namespace, metadata.name)`. La presencia de **cualquier** recurso
     `SynapseQuotaPolicy` activa la aplicación de cuotas salvo con `SYNAPSE_QUOTAS_MODE=disabled`.
3. **Validación de esquemas y colisiones en cerrado**:
   - Todos los `spec` de CRD rechazan campos desconocidos (`deny_unknown_fields`).
   - Si dos CRDs reclaman el mismo `alias` de ruta, `policy` de guardrails, `name` de servidor MCP o
     `id` de agente A2A (por ejemplo en dos namespaces distintos bajo `SYNAPSE_K8S_NAMESPACE=*`), si
     dos reglas de cuota comparten el mismo `name` entre `quotas.toml` y los CRDs
     `SynapseQuotaPolicy`, o si un CRD referencia una política de guardrails inexistente con
     `SYNAPSE_GUARDRAILS=required`, la recarga candidata falla en cerrado y la instantánea activa
     sigue sirviendo tráfico hasta que el CRD conflictivo se corrija o elimine.

### Ejemplos de recursos personalizados {#custom-resource-examples}

#### `SynapseRoute` (`sroute`) {#synapseroute}

Declara una ruta de chat estática o `strategy: jev` o, de forma mutuamente excluyente, un alias
`embedding`:

```yaml
apiVersion: synapse.sustentabilitas.io/v1alpha1
kind: SynapseRoute
metadata:
  name: fast
  namespace: default
spec:
  alias: fast
  policy: default
  aiTaskType: conversation
  strategy: static
  legs:
    - provider: vertex
      model: gemini-3.6-flash
      region: global
    - provider: openai
      model: gpt-4o-mini
```

#### `SynapseGuardrailPolicy` (`sguard`) {#synapseguardrailpolicy}

Declara escáneres de entrada y salida, un `classifier` Jev opcional y saneamiento opcional con
`modelArmor`:

```yaml
apiVersion: synapse.sustentabilitas.io/v1alpha1
kind: SynapseGuardrailPolicy
metadata:
  name: default
  namespace: default
spec:
  mode: block
  scanners:
    - prompt_injection
    - type: secrets
      action: mask
    - type: pii
      action: mask
  outputScanners:
    - type: secrets
      action: mask
  outputHoldbackChars: 256
```

#### `SynapseAccessPolicy` (`srbac`) {#synapseaccesspolicy}

Declara reglas RBAC de denegación por defecto para servidores/herramientas MCP y agentes pares A2A:

```yaml
apiVersion: synapse.sustentabilitas.io/v1alpha1
kind: SynapseAccessPolicy
metadata:
  name: finance-access
  namespace: default
spec:
  rules:
    - name: allow-finance-erp-read
      effect: allow
      agents:
        - "spiffe://prod.acme.internal/ns/finance/sa/*"
      tenants:
        - acme
      mcp:
        - server: erp
          tools:
            - "get_*"
            - "list_*"
      a2aAgents:
        - invoice-agent
    - name: deny-destructive-tools
      effect: deny
      mcp:
        - server: "*"
          tools:
            - "delete_*"
            - "drop_*"
```

#### `SynapseMcpServer` (`smcp`) {#synapsemcpserver}

Registra un servidor MCP gobernado sobre Streamable HTTP con expansión `${ENV_VAR}` en encabezados de
salida:

```yaml
apiVersion: synapse.sustentabilitas.io/v1alpha1
kind: SynapseMcpServer
metadata:
  name: erp
  namespace: default
spec:
  url: https://erp-mcp.internal/mcp
  policy: default
  headers:
    Authorization: "Bearer ${ERP_MCP_TOKEN}"
```

#### `SynapseA2aAgent` (`sa2a`) {#synapsea2aagent}

Registra un agente par A2A ya sea con un objeto `card` en línea o descargando `cardUrl` (por defecto
`{endpointUrl}/.well-known/agent.json` cuando se omiten tanto `card` como `cardUrl`):

```yaml
apiVersion: synapse.sustentabilitas.io/v1alpha1
kind: SynapseA2aAgent
metadata:
  name: invoice-agent
  namespace: default
spec:
  name: Invoice Agent
  description: Extracts structured line items from supplier invoices
  endpointUrl: http://invoice-svc.default.svc.cluster.local:8000/a2a
  cardUrl: http://invoice-svc.default.svc.cluster.local:8000/.well-known/agent-card.json
  tags:
    - finance
  policy: default
```

#### `SynapseQuotaPolicy` (`squota`) {#synapsequotapolicy}

Declara límites de tasa, topes de concurrencia activa y cuotas móviles de gasto en USD en las
superficies de Modelos, MCP y A2A (consulta
[Cuotas y limitación de tasa](../configuration/quotas-and-rate-limiting.md)):

```yaml
apiVersion: synapse.sustentabilitas.io/v1alpha1
kind: SynapseQuotaPolicy
metadata:
  name: finance-quotas
  namespace: default
spec:
  rules:
    - name: tenant-standard
      scopeBy: tenant
      surfaces:
        - model
        - mcp
        - a2a
      tenants:
        - "*"
      requestsPerMinute: 120
      burstRequests: 150
      maxConcurrent: 16
      tokensPerMinute: 200000
      burstTokens: 250000
      hourlyUsd: 10.0
      dailyUsd: 100.0
      monthlyUsd: 1500.0
    - name: finance-agent-mcp-cap
      scopeBy: agent
      surfaces:
        - mcp
        - a2a
      agents:
        - "spiffe://prod.acme.internal/ns/finance/sa/*"
      mcpServers:
        - "erp*"
      a2aAgents:
        - "invoice-*"
      requestsPerMinute: 60
      maxConcurrent: 8
```

## Apagado ordenado y ciclo de vida del pod en Kubernetes {#graceful-shutdown}

Al recibir `SIGTERM` o `SIGINT`, `synapse-gateway` ejecuta una secuencia de apagado ordenada y
acotada por `SYNAPSE_SHUTDOWN_TIMEOUT_SECS` (por defecto `30`, rango válido `1..=3600`):

1. **Dejar de aceptar conexiones nuevas y detener watches en segundo plano**: el listener de la API
   (tanto HTTP en claro como SPIFFE mTLS / TLS mediante `serve_tls_with_drain`), el listener de
   administración, el listener de métricas, el vigilante de archivos y los bucles watch de CRDs de
   Kubernetes dejan de aceptar trabajo nuevo de inmediato.
2. **Drenar las peticiones en curso**: los streams HTTP/1.1 y HTTP/2 abiertos —incluidas las
   respuestas SSE en streaming y las llamadas activas a herramientas o agentes— continúan hasta
   completarse dentro de `SYNAPSE_SHUTDOWN_TIMEOUT_SECS`. Las conexiones que sigan colgadas al
   agotarse el presupuesto se abortan limpiamente.
3. **Vaciar el registro de costes (`LedgerHandle::shutdown`)**: una vez que los manejadores HTTP
   terminan de encolar eventos de uso, el trabajador en segundo plano del registro vacía en orden
   FIFO todas las filas `UsageEntry` pendientes hacia SQLite, Postgres, Pub/Sub o SNS (con al menos
   `1s` garantizado de presupuesto de vaciado incluso si el drenaje de conexiones consumió
   `SYNAPSE_SHUTDOWN_TIMEOUT_SECS`).

En Kubernetes, configura `terminationGracePeriodSeconds` por encima de
`SYNAPSE_SHUTDOWN_TIMEOUT_SECS` (más cualquier retardo `preStop` usado para que Ingress o kube-proxy
retiren el pod de los endpoints antes de cerrar el listener), de modo que kubelet nunca envíe
`SIGKILL` a mitad del vaciado:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: synapse-gateway
spec:
  replicas: 2
  template:
    spec:
      serviceAccountName: synapse-gateway
      terminationGracePeriodSeconds: 45
      containers:
        - name: synapse-gateway
          image: sustentabilitas/synapse-gateway:2.0.10
          env:
            - name: SYNAPSE_K8S_WATCH
              value: "true"
            - name: SYNAPSE_CONFIG_WATCH
              value: "true"
            - name: SYNAPSE_SHUTDOWN_TIMEOUT_SECS
              value: "30"
          lifecycle:
            preStop:
              exec:
                command: ["sleep", "5"]
```
