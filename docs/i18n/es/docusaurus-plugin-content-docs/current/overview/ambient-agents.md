---
sidebar_position: 4
title: Agentes ambientales
description: Cómo convierte Synapse un impulso externo en una tarea A2A duradera y gobernada — el ciclo de vida, las interacciones humano-en-el-bucle, el modelo de lease, la persistencia y lo que este gateway deliberadamente no hace.
---

Un **agente ambiental** (ambient agent) es aquel que inicia trabajo a partir de un evento en
lugar de un turno de chat: un webhook, un mensaje de cola, una programación. El término se usa
de dos formas distintas en la literatura actual del sector. Parte del material de gateways
empresariales usa "ambiental" para agentes que se sitúan en el plano de datos y actúan sobre
tráfico ya en curso — más cerca de un sidecar de malla que de un agente. El trabajo de
LangChain sobre ambient agents lo usa para la forma opuesta: un agente disparado por un evento,
que luego se ejecuta el tiempo suficiente, y sin supervisión suficiente, como para necesitar su
propia durabilidad, capacidad de reanudación y una forma de meter a un humano en el bucle.
**Synapse implementa el segundo sentido.** No intercepta ni reescribe tráfico en nombre de un
agente fuera de la superficie del [proxy A2A](../synapse-family/a2a/overview.md) que ya posee;
lo que añade es un registro duradero de una tarea, un log reproducible de lo que le ocurrió y
una puerta en la que un humano puede retenerla.

## Del impulso al estado terminal {#from-impulse-to-terminal-state}

Un impulso es un `message/send` (o un equivalente en streaming) que no lleva id de tarea.
Synapse acuña uno solo después de que esa llamada ha superado todas las comprobaciones de
admisión — una llamada rechazada o limitada por cuota no deja ningún registro, porque nunca
llegó a intermediarse de verdad:

```text
impulse (message/send, no task id)
  │
  ▼
identity → access policy → quota lease → guardrail lane     (ver "Dónde se sitúa la gobernanza," más abajo)
  │  all pass
  ▼
Submitted ──first upstream frame──────────────────▶ Working
                                                        │
                   ┌────────────────────────────────────┼─────────────────────────────┐
                   ▼                                     ▼                             ▼
       guardrail match, action="approve"      upstream asks a question      upstream frame reports
       or agent requiresApproval=true          (ordinary A2A continuation)   a terminal state directly
                   │                                     │                             │
                   ▼                                     ▼                             ▼
            InputRequired (parked,              InputRequired (no parked      Completed / Canceled /
            approval artifact)                  request — caller answers     Failed / Rejected
                   │                             with message/send)
       ┌───────────┼────────────┐                        │
       ▼           ▼            ▼                        ▼
   approved     rejected     nobody decides        caller's message/send
   (dispatch    (Rejected)   within                 resumes the task under
   worker                    SYNAPSE_TASKS_         Synapse's existing lease
   claims the                APPROVAL_TTL_SECS      rules
   lease, calls      Rejected, failure_reason
   upstream,         = "approval_expired"
   resumes
   Working)
       │
       ▼
   quota re-checked at dispatch time, can still say no:
   Rejected, failure_reason = "quota_after_approval"
```

Fuera de este diagrama se aplican tres transiciones propias del broker en cualquier estado no
terminal: tanto un veredicto `block` del guardrail como un rechazo por cuota en una llamada
*ordinaria* (sin aprobación) van directos a `Rejected`; un `tasks/cancel` de cliente o de
administrador va a `Canceled`; y un upstream que permanece inalcanzable más allá del
presupuesto de reintentos de Synapse va a `Failed` con `failure_reason =
"upstream_unavailable"`. Una cuarta, `lease_expired`, pertenece al reaper y se cubre en
[Durabilidad y el modelo de lease](#durability-and-the-lease-model) — es más estrecha que
"cualquier tarea abandonada", y esa distinción merece su propia sección.

Nótese lo que falta en la parte superior del diagrama: no existe ninguna ruta HTTP que cree una
tarea. La creación de tareas es una API de Rust (`TaskBroker::create`) de la que `message/send`
resulta ser la primera llamante. Eso es deliberado — ver
[Lo que aún no está construido](#not-yet-built-the-trigger-plane).

## Dónde se sitúa la gobernanza en ese flujo {#where-governance-sits}

Cada control que un operador configura en otra parte de esta documentación se ejecuta sobre la
misma petición antes de que una tarea se cree o se continúe, en un orden fijo — el mismo orden
que documenta la [guía de cuotas](../configuration/quotas-and-rate-limiting.md#pipeline-execution-order)
para cada superficie, A2A incluida:

```text
Inbound A2A call
  │
  ▼
1. GatewayAuth          SPIFFE mTLS / RFC 9449 DPoP / OIDC JWTs — populates verified identity
  ▼
2. AccessPolicy         access_policy.toml — allow/deny this agent_id/tenant/scope combination
  ▼
3. ExtensionChain       extensions.toml — synchronous webhook/envoy_http callouts, if configured
  ▼
4. QuotaTracker         quotas.toml / SynapseQuotaPolicy — acquires a quota lease (RAII)
  ▼
5. GuardEngine          guardrails.toml — scanners, then the Jev classifier if configured
  │
  ├─ for a brand-new message/send that reached here: a task row is created now
  │
  ▼
6. Notify / Approve     guardrail action, or the agent's requiresApproval flag (see below)
  ▼
7. Upstream agent call → cost-ledger row (op = "a2a_call") + trace span
```

El `traceparent` de una tarea se captura en el momento de su creación y se transporta en cada
frame posterior, de modo que una herramienta de trazas puede seguir un impulso desde la
petición entrante a través de cada continuación y la eventual llamada de dispatch. La fila del
ledger de costes y el lease de cuota son ambos por llamada, no por tarea: una tarea de larga
duración que abarca varias continuaciones y una aprobación despachada acumula varias filas de
ledger y varias adquisiciones de cuota a lo largo de su vida, no una sola.

## Humano en el bucle: Notify, Question, Review {#human-in-the-loop}

El humano-en-el-bucle aquí son tres interacciones distintas, no una, cada una con su propia
representación A2A:

| Interacción | Representación A2A | ¿Bloqueante? | Origen |
|---|---|---|---|
| **Question** | `input-required`; quien llama responde con `message/send` llevando el id de la tarea | sí | agente upstream |
| **Review** | `input-required` + artefacto de aprobación; un operador lo resuelve en el router de administración | sí | política de guardrail del gateway o `requiresApproval` |
| **Notify** | evento añadido al log, entregado por push; sin cambio de estado | no | política de guardrail del gateway |

**Question** no necesita ninguna superficie nueva: un agente upstream emite `input-required`,
Synapse lo registra, y quien llama reanuda con un `message/send` ordinario contra el mismo id de
tarea.

**Review** es la aportación propia del gateway. Un escáner de guardrail configurado con
`action = "approve"`, o un agente registrado con `requiresApproval: true`, aparca la petición en
lugar de reenviarla: se guarda el cuerpo JSON-RPC original, la tarea pasa a `input-required`, y
quien llama recibe de vuelta un `Task` (o un frame `TaskStatusUpdateEvent`, para una llamada en
streaming) con un artefacto de aprobación — el stream se cierra entonces de forma limpia sin
`final: true`, porque la tarea en sí no es terminal. **Solo los escáneres de riesgo de acción
pueden aparcar**: `data_exfil`, `isolation_bypass`, `role_override` y `ban_substrings`.
`secrets` y `pii` tienen prohibido `action = "approve"` al arrancar, porque aparcar persiste en
el almacén de tareas exactamente el payload que un escáner acaba de marcar — y una credencial
marcada no debe llegar nunca ahí. La validación que impone esto no es simétrica entre los dos tipos
de escáner. Cada patrón de `secrets` tiene codificado `Severity::Block`, así que un escáner `secrets`
*sin definir* — sin acción fijada — ya resuelve a `block` y es seguro junto a un escáner que aprueba
en la misma política; la validación lo deja pasar. `pii` no es uniforme: una coincidencia validada
por checksum (tarjeta de crédito vía Luhn, IBAN vía mod-97) es `Block`, pero una coincidencia solo de
forma (email, teléfono — nada que verificar por checksum) es `Severity::Warn`, que una acción sin
definir resuelve a `log` — así que un escáner `pii` sin definir *no* es seguro, y falla la validación
al arrancar. La única forma en que `secrets` falla el mismo control es con una anulación *explícita*:
fijarlo a `log` o `notify` neutraliza su propio valor por defecto de `Block` codificado y deja pasar
sin bloquear ni enmascarar una credencial marcada, lo que falla la validación por la misma razón que
un escáner `pii` sin definir.

La resolución ocurre en el router de administración, acotada por tenant:

```text
POST /internal/tasks/{id}/approve    { "note": "...", "message": { ... } }
POST /internal/tasks/{id}/reject     { "note": "..." }
```

Un `message` opcional en `approve` sustituye la petición aparcada antes de enviarla upstream —
un operador corrigiendo una acción, no solo aceptándola o rechazándola — y ese reemplazo se
vuelve a escanear a través de la misma política de guardrail antes del despacho, de modo que
editar para sortear la puerta no es una opción. Estas rutas se montan en el router de
administración que esté activo, igual que cualquier otra ruta de administración — pero
**configurar un escáner que aparca, o `requiresApproval`, mientras el router de administración
sigue en su listener dedicado es un fallo de arranque**, no una ruta silenciosamente sin
autenticar: una puerta de aprobación se rechaza por completo en lugar de servirse sin
autenticar, y `SYNAPSE_ADMIN_ADDR=shared` es lo que le permite heredar el mismo `GatewayAuth`
que cualquier otra ruta `shared` de administración. Sin ningún escáner o agente configurado
para aparcar, nada obliga a `SYNAPSE_ADMIN_ADDR=shared`, y estas rutas mantienen el mismo modelo
de confianza de listener dedicado que `/internal/reload` — un mecanismo heredado de cabeceras
`x-synapse-*`, no verificación criptográfica. La autenticación del listener dedicado en sí queda
explícitamente fuera del alcance de este proyecto. Las aprobaciones están acotadas por tenant, y
tanto un id de tarea desconocido como uno de otro tenant devuelven `404`, nunca `403` — una
sonda entre tenants no debe poder aprender que una tarea existe.

Una aprobación aparcada que nadie resuelve expira a los `SYNAPSE_TASKS_APPROVAL_TTL_SECS`
(86 400 s / 24 h por defecto) hacia `Rejected`, `failure_reason = "approval_expired"`. Una
aprobación que sí se concede todavía no está terminada: `dispatch.rs` ejecuta un worker en
segundo plano que reclama el lease de la tarea, realiza la llamada upstream y retoma el
intermediado — nadie mantiene abierta la petición original horas después, así que la
notificación push, `tasks/get` o `tasks/resubscribe` son cómo quien llama acaba conociendo el
resultado. Ese worker vuelve a comprobar la cuota justo antes de la llamada, y una denegación
ahí es un resultado distinto de un rechazo por cuota ordinario previo a la aprobación:
`Rejected`, `failure_reason = "quota_after_approval"`. **La aprobación nunca es una vía para
saltarse un techo de gasto** — el motivo de fallo diferenciado existe para que eso sea
diagnosticable en lugar de parecer un error.

Entre "aprobada" y "el worker la reclama de verdad", la tarea permanece en `input-required` con
su petición aparcada ya consumida. El listado de bandeja de entrada (`GET /internal/tasks`,
filtrable por estado y agente, con el artefacto de aprobación de cada fila incluido en línea) no
puede distinguir estas dos filas en `input-required` solo por el estado, pero tampoco las
confunde: una fila que de verdad sigue esperando una decisión lleva su artefacto de aprobación;
una fila aprobada-pero-aún-no-despachada reporta `"artifact": null`, porque la fila aparcada
detrás de ella ya no existe. Una segunda llamada a `approve` o `reject` sobre ese mismo id
devuelve `already_resolved` en lugar de volver a ejecutar nada.

**Notify** es la mitad barata: un escáner de guardrail puede configurarse con
`action = "notify"` para reenviar la petición sin cambios mientras añade un evento de
notificación al log de la tarea y lo entrega a cualquier destino push registrado — sin aparcar,
sin almacenar el payload, sin cambio de estado. Como nunca persiste el contenido coincidente, no
lleva ninguna de las restricciones de `secrets`/`pii` de arriba.

## Durabilidad y el modelo de lease {#durability-and-the-lease-model}

Lo que sobrevive a un reinicio es exactamente lo que guarda el almacén de tareas: el registro de
la tarea, su log de eventos y cualquier configuración de notificación push. Un replica que muere
y vuelve (o un replica distinto que atiende la siguiente petición) lee las mismas filas; nada
del historial de una tarea vive solo en la memoria de un proceso. Un **segundo replica** que
atiende una continuación sobre una tarea cuyo stream upstream en vivo pertenece a otro replica
no se conecta upstream por sí mismo — sigue el almacén, sondeando a `SYNAPSE_TASKS_TAIL_POLL_MS`
(250 ms por defecto) hasta un evento terminal o hasta que el cliente se desconecta.

**El lease tiene tres propietarios, distinguibles por el prefijo de la columna
`lease_owner`** — esta es toda la razón de ser de la identidad de replica (`HOSTNAME`, con
reserva a un id aleatorio para un proceso sin ese valor):

- `dispatch-<replica>` — el worker en segundo plano que ejecuta una acción aprobada.
- `live-<replica>` — la ruta de petición en vivo que intermedia la propia llamada de un cliente.
- `reap-<replica>` — el reaper recuperando la tarea de un replica presuntamente muerto.

El dispatcher y el reaper tratan el lease como **autoritativo**: ante un conflicto, se retiran y
esperan al siguiente barrido. La ruta de petición en vivo lo trata como **consultivo
(advisory)**: registra una advertencia nombrando al poseedor actual, incrementa
`synapse_a2a_task_lease_contention_total`, y aun así continúa con la propia llamada del
cliente — fallar una petición legítima porque un barrido en segundo plano de 30 segundos
resulta tener el lease sería peor que la contención que evita. La consecuencia honesta es que
una petición de cliente y un despacho en segundo plano *pueden* estar en curso sobre una misma
tarea a la vez; el lease hace eso visible y contable, no imposible.

El heartbeat que mantiene vivo un lease activo se renueva a `SYNAPSE_TASKS_HEARTBEAT_SECS`
(10 s por defecto) — pero limitado a, como máximo, un tercio de `SYNAPSE_TASKS_LEASE_TTL_SECS`
(30 s por defecto), de modo que fijarlo más alto que eso no tiene ningún efecto.

**Lo que el reaper recupera realmente es más estrecho que "tareas abandonadas."** Solo mira
filas que son a la vez no terminales *y* que en ese momento llevan un lease expirado. Un stream
que termina de forma limpia — el cliente se desconecta, la llamada upstream devuelve EOF, un
panic se desenrolla — libera su lease al salir en lugar de dejarlo expirar, así que una tarea
que queda no terminal por un replica que *sobrevivió* pasa a no tener lease, no a tener un lease
expirado, y a partir de ahí es permanentemente invisible para el reaper. El alcance real del
reaper es solo el subconjunto de caídas: un replica que murió mientras aún sostenía el lease.
Cuando actúa, transiciona la tarea a `Failed` con `failure_reason = "lease_expired"`.
Relacionado, y hoy sin límite: una tarea que llega a `Working` y nunca se continúa, cuyo
replica nunca llegó a caerse, simplemente permanece en `Working` para siempre — nada en el
árbol de código la barre. `SYNAPSE_TASKS_EVENT_RETENTION_SECS` existe como ajuste, pero ningún
trabajo en segundo plano de este código lo lee hoy para borrar nada; trátese como reservado, no
aplicado, por ahora.

Una tarea también puede marcarse como **`degraded`** sin cambiar el estado que reporta — un
indicador de diagnóstico, independiente de `state`, que se fija cuando el registro del broker
sobre lo que realmente ocurrió puede estar incompleto: un frame upstream cuyo estado no pudo
interpretarse, un append al log de eventos que falló en modo `Broker`, o un `tasks/cancel` cuya
confirmación upstream expiró por tiempo. `tasks/get` y `tasks/resubscribe` reportan `degraded`
con honestidad en lugar de presentar un estado que el gateway no puede respaldar de verdad.

Una advertencia más, adyacente al lease, que merece decirse con claridad: la entrega de
notificaciones push vuelve a resolver y fija la dirección de destino en cada intento, y rechaza
los rangos privados, loopback, link-local y de espacio de direcciones compartido/CGNAT
(`100.64.0.0/10`) como protección SSRF. Un destino webhook en una dirección de rango CGNAT de
Tailscale u otro proveedor similar será rechazado por ese motivo, no por un fallo de red —
`SYNAPSE_TASKS_PUSH_ALLOWLIST` es la vía de escape para un despliegue que la necesite.

## Persistencia: el contrato del almacén {#persistence}

Todo lo anterior está implementado contra un único trait, `TaskStore`, con un backend
seleccionado por `SYNAPSE_TASKS_BACKEND` (`sqlite` o `postgres` hoy) en lugar de bifurcado en el
código. El valor del trait no es la interfaz — es la **suite de conformidad**
(`synapse_task_store::conformance::run_conformance_suite`) que demuestra que un backend cumple
de verdad cinco garantías:

1. **Números de secuencia monótonos y sin huecos** — `append_event` devuelve un `seq`
   estrictamente creciente por tarea, sin huecos y sin reutilización, incluso bajo appends
   concurrentes.
2. **Leases por comparación-e-intercambio (CAS)** — `claim_lease` nunca sobrescribe en
   silencio a un poseedor vivo; una carrera perdida se reporta como `Conflict`, nunca como una
   doble reclamación.
3. **Inmutabilidad del estado terminal** — el propio backend rechaza una transición fuera de un
   estado terminal, no solo una comprobación del lado de quien llama.
4. **Lectura de las propias escrituras (read-your-writes)** — un evento que se añadió con éxito
   es inmediatamente visible en la siguiente lectura, que es lo que hace real la garantía de
   reproducción del modo `Broker`.
5. **Aparcar-y-transicionar atómico** — aparcar una petición y mover la tarea a
   `input-required` ocurren como una única operación indivisible.

Quien añada un backend — en el propio árbol o de terceros — debe ejecutar esta suite contra un
almacén nuevo y pasar cada caso; ese es el contrato real, no solo las firmas del trait. El test
de conformidad del backend SQLite incluido en el árbol se ejecuta en CI, en un job dedicado que
compila y prueba la característica (`feature`) `tasks-sqlite` en cada push y pull request; el
equivalente del backend de Postgres está condicionado a una base de datos en vivo
(`SYNAPSE_TEST_POSTGRES_DSN`) que CI no proporciona, así que su corrección descansa hoy en que
el SQL sea seguro por construcción (bloqueo a nivel de fila) y no en una ejecución observada que
haya pasado.

## Lo que Synapse no es {#what-synapse-is-not}

Esta es la frontera que más a menudo se malinterpreta, así que conviene decirla directamente:

- **Synapse no ejecuta el bucle del agente.** Intermedia llamadas a agentes que se ejecutan en
  otro lugar; el razonamiento, el uso de herramientas y la planificación dentro de un turno de
  agente no son competencia de este gateway — este gateway no tiene ningún componente que ejecute
  los pasos de razonamiento interno de un agente.
- **Synapse no guarda memoria del agente.** Persiste el *estado* de la tarea — qué ocurrió, en
  qué orden, a la espera de qué — no un almacén con namespace que un agente lea para "recordar"
  a un usuario o una decisión anterior. Un gateway que acumulara eso habría dejado de ser un
  gateway.
- **Synapse no distribuye una interfaz de bandeja de entrada.** `GET /internal/tasks?state=input-required`
  es la consulta que renderizaría una interfaz de bandeja de entrada de agentes — filtrable,
  paginada, con el artefacto de aprobación o de pregunta de cada fila incluido en línea para que
  un cliente no necesite una petición extra por fila — pero es la consulta, no la interfaz.
  Construir esa interfaz queda en manos de quien opere una.

## Lo que aún no está construido: el plano de disparo {#not-yet-built-the-trigger-plane}

Todo lo anterior responde a "qué pasa una vez que una tarea existe." Nada en este árbol de
código responde todavía a "qué crea una desde fuera de una llamada A2A" — un receptor de
webhooks, un consumidor de cola, una programación, o un enlace general evento-a-agente.
`TaskBroker::create` ya es una API de Rust sencilla, alcanzable con `default-features = false`
e independiente de la superficie HTTP, específicamente para que un futuro plano de disparo (o
un embebedor como `wine2o2` o `talos`) tenga un punto de entrada estable al que llamar. Pero
este proyecto no distribuye hoy ninguna ruta HTTP, consumidor o planificador que la llame desde
un evento externo — `message/send` y sus equivalentes en streaming son sus únicos llamantes en
este código, y un enlace general disparo-a-tarea es arquitectura objetivo, no comportamiento
distribuido, hasta que ese plano esté realmente construido.

## Configuración {#configuration}

Cada variable `SYNAPSE_TASKS_*` está listada bajo
[Tareas A2A duraderas](../configuration/environment-variables.md#a2a-durable-tasks) en la
referencia de variables de entorno, con dos cosas que merece la pena señalar aquí y no solo en
una tabla: los propios intervalos de sondeo del dispatcher y del reaper (5 s) y los tiempos de
espera de sus llamadas HTTP salientes (30 y 120 s, respectivamente) están fijos en `main.rs`, no
son variables de entorno, a diferencia de cada ajuste vecino — así que hoy no hay nada que
ajustar ahí — y el límite `ttl/3` de `SYNAPSE_TASKS_HEARTBEAT_SECS` (arriba) significa que
tampoco es un dial libre.
