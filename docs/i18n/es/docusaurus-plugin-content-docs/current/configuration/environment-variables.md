---
sidebar_position: 1
title: Variables de entorno
description: Todas las variables de entorno que lee el gateway Synapse, con su valor por defecto y lo que controlan.
---

El binario del gateway Synapse se configura con variables de entorno, además de los archivos
TOML cuyas rutas definen algunas de ellas. Las propias variables de entorno se leen una sola vez al
arrancar el proceso, mientras que los archivos TOML a los que apuntan (y los CRDs de Kubernetes con
`SYNAPSE_K8S_WATCH=true`) pueden recargarse en caliente de forma atómica sin reiniciar; consulta
[Kubernetes y recarga en caliente](../deployment/kubernetes-and-hot-reload.md).

## Servidor {#server}

| Variable | Valor por defecto | Descripción |
|---|---|---|
| `SYNAPSE_ADDR` | `0.0.0.0:8080` | Dirección y puerto de la API: todos los endpoints HTTP excepto las métricas. |
| `SYNAPSE_ADMIN_ADDR` | `127.0.0.1:8081` | Dirección y puerto de los endpoints internos de administración (`/internal/reload`, `/internal/reload/status`, `/internal/a2a/*`, `/internal/mcp/*`). `shared` los sirve en `SYNAPSE_ADDR` detrás de `GatewayAuth`. Los listeners de administración dedicados no tienen autenticación: mantén esta dirección privada. |
| `SYNAPSE_METRICS_ADDR` | `0.0.0.0:9090` | Dirección y puerto del endpoint de Prometheus, `GET /metrics`. Debe ser una dirección IP y un puerto; un nombre de host hace fallar el arranque. |

## Archivos de configuración {#configuration-files}

Las rutas relativas se resuelven contra el directorio de trabajo del gateway. En la imagen de
Docker es `/app`, así que los valores por defecto apuntan a los archivos de `/app/config`.

| Variable | Valor por defecto | Descripción |
|---|---|---|
| `SYNAPSE_ROUTES_PATH` | `config/routes.toml` | Alias de ruta, sus tramos y niveles. Obligatorio salvo con `SYNAPSE_K8S_WATCH=true`. Consulta [Rutas](routes.md). |
| `SYNAPSE_PRICING_PATH` | `config/pricing.toml` | Precios por `provider:model`, usados para calcular el coste de las filas del registro de costes. Obligatorio salvo con `SYNAPSE_K8S_WATCH=true`. Consulta [Precios](pricing.md). |
| `SYNAPSE_GUARDRAILS_PATH` | `config/guardrails.toml` | Políticas de guardrails. Obligatorio salvo con `SYNAPSE_GUARDRAILS=optional` o cuando los CRDs `SynapseGuardrailPolicy` aportan las políticas. Consulta [Política de guardrails](guardrails-policy.md). |
| `SYNAPSE_HARNESSES_PATH` | `config/harnesses.toml` | Catálogo de bases de ejecución UHP (`[bases]`), semillas de arnés (`[harnesses]`) y tablas de enrutamiento 2D `(profile × tier)` (`[harness_routes]`). Opcional. Consulta [Enrutador Jev 2D de arneses](../guides/jev-harness-router.md). |
| `SYNAPSE_AI_TASK_TYPES_PATH` | `config/ai_task_types.toml` | Asigna los alias de ruta al tipo de tarea de IA que se registra en las filas del registro de costes. Opcional: sin el archivo, todas las peticiones registran `simple`. Consulta [Tipos de tarea de IA](../guides/tenant-attribution.md#ai-task-types). |
| `SYNAPSE_A2A_PATH` | `config/a2a.toml` | Archivo semilla del registro de agentes A2A en memoria que se sirve en el puerto de la API (rutas públicas) y en `SYNAPSE_ADMIN_ADDR` (rutas de administración). Opcional: sin el archivo, el registro empieza vacío. |
| `SYNAPSE_MCP_PATH` | `config/mcp.toml` | Archivo semilla del registro de servidores MCP en memoria (`GET /mcp/servers`, `/mcp/{server}` y `/internal/mcp/servers`), con soporte para expansión `${ENV_VAR}` en encabezados de salida (escape `$${LITERAL}`). Opcional: sin el archivo, el registro empieza vacío; si existe y referencia variables `${ENV_VAR}` no definidas o vacías, el arranque falla de inmediato. Consulta [Registro MCP](../synapse-family/mcp/registration.md). |
| `SYNAPSE_ACCESS_POLICY_PATH` | `config/access_policy.toml` | Política declarativa RBAC de denegación por defecto para servidores/herramientas MCP y agentes A2A. Su comportamiento cuando falta depende de `SYNAPSE_ACCESS_POLICY_MODE`. Consulta [Política de acceso (RBAC)](access-policy.md). |
| `SYNAPSE_EXTENSIONS_PATH` | `config/extensions.toml` | Extensiones de Servicio síncronas externas (llamadas de políticas `webhook` y `envoy_http`) en las superficies de Modelos, MCP y A2A. Su comportamiento cuando falta depende de `SYNAPSE_EXTENSIONS_MODE`. Consulta [Extensiones de servicio](service-extensions.md). |
| `SYNAPSE_QUOTAS_PATH` | `config/quotas.toml` | Límites declarativos de tasa, topes de concurrencia y cuotas móviles de gasto en USD en las superficies de Modelos, MCP y A2A. Su comportamiento cuando falta depende de `SYNAPSE_QUOTAS_MODE`. Consulta [Cuotas y limitación de tasa](quotas-and-rate-limiting.md). |

## Recarga en caliente, CRDs de Kubernetes y apagado {#hot-reload-and-kubernetes-crds}

Consulta [Kubernetes y recarga en caliente](../deployment/kubernetes-and-hot-reload.md) para ver la
arquitectura, las reglas de precedencia y los manifiestos.

| Variable | Valor por defecto | Descripción |
|---|---|---|
| `SYNAPSE_CONFIG_WATCH` | `false` | `true` (o `1`) sondea las diez rutas de archivos de configuración (siguiendo los enlaces simbólicos `..data` de ConfigMaps de Kubernetes) y lanza una recarga atómica en caliente cuando cambia su huella de contenido. Los valores booleanos desconocidos detienen el arranque. |
| `SYNAPSE_CONFIG_WATCH_INTERVAL_SECS` | `5` | Intervalo de sondeo en segundos para `SYNAPSE_CONFIG_WATCH` (`>= 1`; `0` o valores no enteros detienen el arranque). |
| `SYNAPSE_K8S_WATCH` | `false` | `true` (o `1`) ejecuta una sincronización inicial bloqueante e inicia watches NDJSON en vivo para los CRDs `synapse.sustentabilitas.io/v1alpha1` (`SynapseRoute`, `SynapseGuardrailPolicy`, `SynapseAccessPolicy`, `SynapseMcpServer`, `SynapseA2aAgent`, `SynapseQuotaPolicy`). |
| `SYNAPSE_K8S_API_URL` | `https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT` | URL base `http://` o `https://` explícita del servidor de API de Kubernetes (sin userinfo, query ni fragmento). Obligatoria con `SYNAPSE_K8S_WATCH=true` fuera de un clúster sin `KUBERNETES_SERVICE_HOST`. |
| `SYNAPSE_K8S_NAMESPACE` | Namespace del ServiceAccount o `default` | Namespace único a observar, o `*` para observar todos los namespaces del clúster. Si no se define, lee `/var/run/secrets/kubernetes.io/serviceaccount/namespace` y recurre a `default`. |
| `SYNAPSE_K8S_TOKEN_PATH` | `/var/run/secrets/kubernetes.io/serviceaccount/token` | Archivo de token Bearer proyectado del ServiceAccount releído del disco antes de cada petición a la API de Kubernetes. |
| `SYNAPSE_K8S_CA_PATH` | `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt` | Paquete CA PEM usado para verificar el certificado del servidor de API de Kubernetes en conexiones `https://`. |
| `SYNAPSE_SHUTDOWN_TIMEOUT_SECS` | `30` | Tiempo máximo en segundos (`1..=3600`) al recibir `SIGTERM` o `SIGINT` para drenar streams HTTP/TLS en curso, detener watchers en segundo plano, vaciar las filas pendientes del registro de costes (`LedgerHandle::shutdown`) y vaciar los spans en búfer de OpenTelemetry (`TracerHandle::shutdown_async`). |

## Proveedores {#providers}

| Variable | Valor por defecto | Descripción |
|---|---|---|
| `SYNAPSE_PROVIDER_VALIDATION` | `strict` | Qué hacer cuando una ruta hace referencia a un proveedor que este proceso no puede construir, porque su credencial no está definida o el id es desconocido. `strict` se niega a arrancar. `lenient` descarta esos tramos, elimina las rutas que se quedan sin tramos y arranca. Cualquier valor distinto de `lenient` equivale a `strict`. |
| `SYNAPSE_GUARDRAILS` | `required` | `required` se niega a arrancar cuando falta el archivo de guardrails, o cuando una ruta, alias de embeddings, agente A2A (`a2a.toml`) o servidor MCP (`mcp.toml`) nombra una política que el archivo no define. `optional` arranca con los guardrails desactivados cuando falta el archivo, y registra un aviso por cada política no definida. Cualquier valor distinto de `optional` equivale a `required`. |
| `SYNAPSE_ACCESS_POLICY_MODE` | `optional` | Controla la aplicación RBAC de `SYNAPSE_ACCESS_POLICY_PATH`: `disabled` ignora el archivo y permite todo acceso MCP/A2A autenticado; `optional` opera de forma permisiva si el archivo no existe y aplica denegación estricta por defecto si existe; `required` se niega a arrancar si el archivo falta o no es válido y aplica denegación estricta por defecto. Un valor desconocido detiene el gateway al arrancar. Consulta [Política de acceso (RBAC)](access-policy.md). |
| `SYNAPSE_EXTENSIONS_MODE` | `optional` | Controla la carga de `SYNAPSE_EXTENSIONS_PATH`: `disabled` ignora el archivo y desactiva las extensiones de servicio; `optional` arranca sin extensiones cuando el archivo realmente no existe, lo analiza y aplica cuando existe, y falla en cerrado ante enlaces simbólicos rotos, directorios o errores de permisos; `required` se niega a arrancar si el archivo falta o no es válido. Un valor desconocido detiene el gateway al arrancar. Consulta [Extensiones de servicio](service-extensions.md). |
| `SYNAPSE_QUOTAS_MODE` | `optional` | Controla la carga de `SYNAPSE_QUOTAS_PATH` y de los CRDs `SynapseQuotaPolicy`: `disabled` omite todos los límites de tasa y cuotas; `optional` arranca sin cuotas cuando no existe ni archivo ni CRD, los aplica cuando están presentes, y falla en cerrado ante enlaces simbólicos rotos, directorios o errores de permisos; `required` se niega a arrancar si no existe ni archivo ni CRD. Un valor desconocido detiene el gateway al arrancar. Consulta [Cuotas y limitación de tasa](quotas-and-rate-limiting.md). |
| `SYNAPSE_PASSTHROUGH_MODELS` | `routed` | `routed` hace que el passthrough de Gemini reenvíe solo un alias de ruta o un modelo que sea un tramo `vertex` de una ruta; cualquier otro recibe `404`. `any` reenvía los modelos desconocidos como un único tramo. Cualquier valor distinto de `any` equivale a `routed`. |

Cada proveedor lee sus propias variables de credencial y de endpoint. La tabla las enumera;
consulta [Proveedores](providers.md) para saber cuáles son obligatorias y cómo las trata la
validación.

| Variable | Valor por defecto | Usada por |
|---|---|---|
| `VERTEX_PROJECT_ID` | — | `vertex` y `[guardrails.<name>.model_armor]`: ID de proyecto de Google Cloud por defecto. |
| `VERTEX_PROJECT` | — | `vertex` y `[guardrails.<name>.model_armor]`: nombre heredado, que solo se lee cuando `VERTEX_PROJECT_ID` no está definida. |
| `VERTEX_LOCATION` | `global` | `vertex` y `[guardrails.<name>.model_armor]`: ubicación para los tramos Vertex nativos sin `region`, los embeddings de Vertex y las plantillas regionales de Model Armor (Model Armor requiere una ubicación regional `!= "global"`). |
| `GOOGLE_APPLICATION_CREDENTIALS` | — | `vertex` y `[guardrails.<name>.model_armor]`: ruta a una clave de cuenta de servicio, leída por Application Default Credentials. |
| `OPENAI_API_KEY` | — | `openai`: clave de API. |
| `OPENAI_BASE_URL` | `https://api.openai.com/v1` | `openai`: URL base de la API. |
| `DASHSCOPE_API_KEY` | — | `qwen`: clave de API de DashScope. |
| `DASHSCOPE_BASE_URL` | `https://dashscope-intl.aliyuncs.com/compatible-mode/v1` | `qwen`: URL base de la API. |
| `OAI_COMPAT_BASE_URL` | — | `oai_compat`: URL base de tu servidor compatible con OpenAI. |
| `OAI_COMPAT_API_KEY` | — | `oai_compat`: clave de API, si tu servidor la necesita. |
| `TYPESAFE_API_KEY` | — | Tramos `typesafe`, rutas `strategy = "jev"` y el passthrough `/typesafe/v1/systemone`. |
| `TYPESAFE_BASE_URL` | `https://api.typesafe.ai` | URL base de la API de TypeSafe, para despliegues autoalojados y pruebas. |

## Streaming y tiempos de espera {#streaming-and-timeouts}

| Variable | Valor por defecto | Descripción |
|---|---|---|
| `SYNAPSE_REQUEST_TIMEOUT_SECS` | `120` | Tiempo máximo, en segundos, para que un tramo produzca su primer fragmento en el carril estándar. Un tramo que lo supera se abandona y se prueba el siguiente. El mismo valor es el tiempo de espera HTTP de cada llamada a un proveedor, y cubre la respuesta completa. |
| `SYNAPSE_STREAM_IDLE_TIMEOUT_SECS` | `60` | Intervalo máximo, en segundos, entre dos fragmentos para las peticiones sin streaming en el carril estándar. Un tramo que se detiene durante ese tiempo falla y se prueba el siguiente. Las peticiones con streaming no tienen tiempo de espera de inactividad una vez que llega su primer fragmento. Consulta [Tiempos de espera](../guides/streaming-and-tools.md#timeouts). |

Ambos valores deben ser números enteros; cualquier otra cosa detiene el gateway al arrancar.
El carril Vertex nativo no tiene tiempo de espera de primer fragmento ni de inactividad: solo
lo limita el tiempo de espera HTTP del proveedor.

## Registro de costes {#ledger}

| Variable | Valor por defecto | Descripción |
|---|---|---|
| `SYNAPSE_LEDGER_BACKENDS` | `sqlite` | Destinos del registro de costes separados por comas: `sqlite`, `postgres`, `pubsub`, `sns`. Cada evento de uso va a todos los destinos. Un nombre desconocido o repetido detiene el gateway al arrancar. |
| `SYNAPSE_LEDGER_BACKEND` | — | Un único destino, que solo se lee cuando `SYNAPSE_LEDGER_BACKENDS` no está definida. |
| `SYNAPSE_LEDGER_SQLITE_DSN` | `sqlite://synapse.db?mode=rwc` | Base de datos SQLite. Recurre a `SYNAPSE_LEDGER_DSN` y, si no, al valor por defecto: un archivo `synapse.db` en el directorio de trabajo. |
| `SYNAPSE_LEDGER_POSTGRES_DSN` | — | Cadena de conexión de Postgres. Recurre a `SYNAPSE_LEDGER_DSN`. Obligatoria para el destino `postgres`. |
| `SYNAPSE_LEDGER_DSN` | — | DSN heredado compartido por los destinos SQLite y Postgres. Es preferible usar las variables de cada destino. |
| `SYNAPSE_LEDGER_PUBSUB_TOPIC` | — | ID del topic de Google Cloud Pub/Sub. Obligatoria para el destino `pubsub`. |
| `SYNAPSE_LEDGER_PUBSUB_PROJECT` | — | Proyecto del topic de Pub/Sub. Recurre a `VERTEX_PROJECT_ID` y, si no, a `VERTEX_PROJECT`. |
| `SYNAPSE_LEDGER_SNS_TOPIC_ARN` | — | ARN del topic de AWS SNS. Obligatoria para el destino `sns`. |
| `SYNAPSE_LEDGER_SNS_REGION` | — | Región de AWS del topic. Sin ella, se aplica la cadena de región por defecto del SDK de AWS. |
| `SYNAPSE_EMBED_DEFAULT_INPUT_PRICE_PER_MTOK` | `0.10` | USD por 1,000,000 de tokens de entrada para los modelos de embeddings sin entrada en `pricing.toml`. Un valor que no se puede interpretar equivale a `0.10`. |
| `SYNAPSE_QUOTA_SYNC_SECS` | `10` | Intervalo en segundos de sincronización en segundo plano del gasto de la flota en Postgres (`0..=3600`; `0` desactiva la sincronización con base de datos; valores fuera de `0..=3600` o no enteros detienen el arranque). Activo cuando el destino `postgres` del registro se conecta. Consulta [Sincronización de gasto en flota multirréplica](quotas-and-rate-limiting.md#postgres-fleet-spend-sync). |

Los destinos `postgres`, `pubsub` y `sns` necesitan las features de Cargo `ledger-postgres`,
`ledger-pubsub` y `ledger-sns`; la imagen de Docker las incluye todas. Un destino cuya feature
falta, o que no puede conectar al arrancar, se registra en el log y se omite. Si no conecta
ningún destino, el gateway arranca igualmente y sirve peticiones sin registrar el uso. Consulta
la [guía del registro de costes](../guides/cost-ledger.md) para saber qué recibe cada destino y
cómo de fiable es la entrega.

## Tenants {#tenancy}

| Variable | Valor por defecto | Descripción |
|---|---|---|
| `SYNAPSE_DEFAULT_TENANT` | `unattributed` | Tenant que se registra para las peticiones sin encabezado `x-synapse-tenant`. |

Consulta [Atribución por tenant](../guides/tenant-attribution.md) para ver los encabezados de
atribución.

## Tareas A2A duraderas {#a2a-durable-tasks}

Consulta [Agentes ambientales](../overview/ambient-agents.md) para ver el ciclo de vida, el
modelo de arrendamiento (lease) y las interacciones humano-en-el-bucle que configuran estas
variables.

| Variable | Valor por defecto | Descripción |
|---|---|---|
| `SYNAPSE_TASKS_MODE` | `disabled` | Modo de arranque del almacén duradero de tareas A2A: `disabled` (el comportamiento actual — sin almacén, sin reescritura de ids, sin registro), `mirror` (registra las transiciones de estado y dispara notificaciones push; sin registro de eventos, sin reanudación, sin puerta de aprobación) o `broker` (añade el registro de eventos, los streams reanudables y la puerta de aprobación). Los valores desconocidos detienen el gateway al arrancar. |
| `SYNAPSE_TASKS_BACKEND` | — | Backend del almacén de tareas: `sqlite` o `postgres`. Obligatorio salvo que `SYNAPSE_TASKS_MODE=disabled`. Un valor que nombra un backend con el que no se compiló este binario, o que no admite el modo `broker` cuando `SYNAPSE_TASKS_MODE=broker` está definido, detiene el gateway al arrancar. |
| `SYNAPSE_TASKS_DSN` | — | Cadena de conexión del almacén de tareas: su propio pool, independiente del de `SYNAPSE_LEDGER_*`. |
| `SYNAPSE_TASKS_LEASE_TTL_SECS` | `30` | Cuánto tiempo, en segundos, sigue siendo válida la reclamación de un replica sobre el lease de una tarea antes de que otro replica pueda reclamarlo. |
| `SYNAPSE_TASKS_HEARTBEAT_SECS` | `10` | Cada cuántos segundos se renueva un lease activo. Se limita a, como máximo, un tercio de `SYNAPSE_TASKS_LEASE_TTL_SECS`; un valor por encima de ese techo (o `0`) no tiene efecto adicional más allá del propio techo. |
| `SYNAPSE_TASKS_TAIL_POLL_MS` | `250` | Intervalo de sondeo, en milisegundos, usado para seguir el stream en vivo de otro replica desde el almacén cuando el replica que atiende la petición no posee la conexión upstream. |
| `SYNAPSE_TASKS_MAX_EVENTS_PER_TASK` | `10000` | Límite por tarea del registro de eventos. Al superarlo, el registro deja de añadir eventos y registra un único evento marcador `truncated`; el stream que ya llega al cliente continúa sin interrupción. |
| `SYNAPSE_TASKS_EVENT_RETENTION_SECS` | `604800` | Ventana de retención configurada, en segundos, para los eventos de una tarea terminal. Ningún barrido en segundo plano de este código lee hoy este valor para borrar nada: se acepta al arrancar pero todavía no se aplica. |
| `SYNAPSE_TASKS_APPROVAL_TTL_SECS` | `86400` | Plazo, en segundos, para una aprobación pendiente. Pasado ese plazo, la tarea pasa a `Rejected` con `failure_reason = "approval_expired"`. |
| `SYNAPSE_TASKS_PUSH_ALLOWLIST` | — | Lista de nombres de host separados por comas exentos de la protección SSRF de las notificaciones push, que de lo contrario rechaza destinos privados, loopback, link-local y de espacio de direcciones compartido/CGNAT (`100.64.0.0/10`). Una entrada vacía (una coma suelta o final) o una entrada con espacios en blanco detiene el gateway al arrancar. |

Las rutas de administración de tareas (`GET /internal/tasks`, `GET /internal/tasks/{id}`,
`POST /internal/tasks/{id}/{cancel,approve,reject}`) se montan en el router de administración
que esté activo, igual que cualquier otra ruta de administración: en el listener dedicado por
defecto (`SYNAPSE_ADMIN_ADDR` sin definir) no llevan autenticación criptográfica, solo el mismo
mecanismo heredado de cabeceras `x-synapse-*` que ya tiene cualquier otra ruta de administración
en listener dedicado. Configurar un escáner de guardrail con `action = "approve"`, o un agente
A2A con `requiresApproval: true`, mientras el router de administración sigue en su listener
dedicado, es un **fallo de arranque** — una puerta de aprobación sin autenticar se rechaza por
completo en lugar de servirse; `SYNAPSE_ADMIN_ADDR=shared` es lo que le permite heredar
`GatewayAuth`. Sin un escáner o agente de ese tipo configurado, nada obliga a
`SYNAPSE_ADMIN_ADDR=shared`, y esas rutas de administración (de solo lectura, en ese caso)
mantienen el mismo modelo de confianza de listener dedicado que `/internal/reload`. Los workers
de fondo del dispatcher y del reaper sondean cada 5 segundos y limitan sus propias llamadas
salientes a 30 y 120 segundos respectivamente — ambos valores fijos en `main.rs`, no variables
de entorno, a diferencia de todas las variables anteriores.

## Telemetría {#telemetry}

Consulta [Métricas](../operating/metrics.md), [Logs](../operating/logging.md) y
[Trazas distribuidas](../operating/tracing.md).

| Variable | Valor por defecto | Descripción |
|---|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | — | URL base `http://` o `https://` de un colector de OpenTelemetry, como `http://otel-collector:4318` (host no vacío; sin userinfo, query ni fragmento). Si está definida, envía métricas por OTLP/HTTP a `<endpoint>/v1/metrics` y spans de traza distribuida por OTLP/HTTP a `<endpoint>/v1/traces` (salvo que `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` la sobrescriba). `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` no se lee. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | — | URL OTLP/HTTP completa explícita para trazas (`http://` o `https://`; sin userinfo, query ni fragmento). Prevalece sobre `<OTEL_EXPORTER_OTLP_ENDPOINT>/v1/traces` para la exportación de trazas. |
| `OTEL_SERVICE_NAME` | `synapse-gateway` | Atributo de recurso `service.name` de OpenTelemetry en las métricas y spans de traza exportados. |
| `OTEL_TRACES_SAMPLER` | `always_on` | Estrategia de muestreo de trazas: `always_on`, `always_off`, `traceidratio`, `parentbased_always_on`, `parentbased_always_off` o `parentbased_traceidratio`. Los valores desconocidos detienen el gateway al arrancar. |
| `OTEL_TRACES_SAMPLER_ARG` | `1.0` | Razón de muestreo en `0.0..=1.0` para `traceidratio` y `parentbased_traceidratio`. Los valores no finitos o fuera de rango detienen el gateway al arrancar. |
| `OTEL_METRIC_EXPORT_INTERVAL` | `60000` | Intervalo de envío OTLP de métricas en milisegundos, leído por el SDK de OpenTelemetry. |
| `SYNAPSE_LOG_FORMAT` | `text` | Formato de salida de los logs: `text` o `json` estructurado de una línea (con `span: { name: "request", trace_id, span_id, request_id }`). Los valores desconocidos detienen el gateway al arrancar. |
| `SYNAPSE_ACCESS_LOG` | `false` | `true` (o `1`) emite una línea `INFO` de log de acceso HTTP de solo metadatos bajo el target `synapse::access` por petición (excluyendo `/health` y `/metrics`). Los valores booleanos desconocidos detienen el gateway al arrancar. |
| `RUST_LOG` | `info` | Filtro de logs, por ejemplo `info` o `synapse=debug`. |

El scraping de Prometheus en `SYNAPSE_METRICS_ADDR`, la propagación W3C de `traceparent` /
`tracestate` y el encabezado de respuesta `x-trace-id` funcionan tanto si la exportación OTLP está
configurada como si no.
