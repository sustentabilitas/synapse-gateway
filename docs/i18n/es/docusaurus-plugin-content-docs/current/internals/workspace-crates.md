---
sidebar_position: 2
title: Crates del workspace
description: Los ocho crates del workspace de Cargo de Synapse, qué hace cada uno, cómo dependen unos de otros y cuáles están publicados.
---

Synapse es un único workspace de Cargo con ocho crates bajo `crates/`. Todos usan la
edición 2021 y tienen la licencia MPL-2.0. Las versiones de esta página son las del
`Cargo.toml` de cada crate en `main`.

| Crate | Versión | Nombre de la biblioteca | Binario | Imagen de Docker | En crates.io |
|---|---|---|---|---|---|
| [`synapse-gateway`](#synapse-gateway) | 3.0.2 | `synapse` | `synapse-gateway` | `sustentabilitas/synapse-gateway` | Sí |
| [`synapse-proxy`](#synapse-proxy) | 1.0.3 | `synapse_proxy` | `synapse-proxy` | `sustentabilitas/synapse-proxy` | Sí |
| [`synapse-context`](#synapse-context) | 2.0.0 | `synapse_context` | — | — | Sí |
| [`synapse-a2a`](#synapse-a2a) | 2.0.0 | `synapse_a2a` | — | — | Sí |
| [`synapse-mcp`](#synapse-mcp) | 3.0.0 | `synapse_mcp` | — | — | Sí |
| [`synapse-registration-store`](#synapse-registration-store) | 1.0.0 | `synapse_registration_store` | — | — | **Todavía no** |
| [`synapse-identity`](#synapse-identity) | 1.0.0 | `synapse_identity` | — | — | **Todavía no** |
| [`synapse-task-store`](#synapse-task-store) | 1.0.0 | `synapse_task_store` | — | — | **Todavía no** |

Una revisión anterior de esta página decía "Los cinco están publicados en crates.io". Las dos
mitades dejaron de ser ciertas: hay ocho crates, y los tres más nuevos nunca se han
publicado, razón por la cual `synapse-gateway 3.0.1` y `synapse-mcp 3.0.0` fallaron ambos en
su trabajo de crates.io mientras sus imágenes de Docker se publicaban sin problema. Véase
[Dependencias entre los crates](#dependencies-between-the-crates) para saber por qué una hoja
sin publicar bloquea a sus dependientes.

## Dependencias entre los crates {#dependencies-between-the-crates}

```text
synapse-gateway ──► synapse-a2a, synapse-identity, synapse-mcp,
                    synapse-registration-store, synapse-task-store

synapse-mcp     ──► synapse-context, synapse-registration-store

synapse-proxy   ──► synapse-context, synapse-identity
```

El gateway y el proxy siguen sin depender el uno del otro. `synapse-a2a`,
`synapse-context`, `synapse-identity`, `synapse-registration-store` y `synapse-task-store`
no tienen dependencias propias dentro del workspace, así que son las hojas.

:::note[Esta lista se deriva, no se mantiene a mano]

Ejecuta `scripts/publish-order.py` para imprimirla a partir de los manifiestos. Es también el
orden de publicación en crates.io, y eso no es cosmético: `cargo publish` resuelve una
dependencia `{ path, version }` desde el **registro**, así que un crate del workspace sin
publicar deja sin publicar a todos sus dependientes, y cargo solo nombra al primero que
falta. Una revisión anterior de esta página decía "Nada en el workspace depende de
`synapse-mcp`", lo que dejó de ser cierto cuando el gateway pasó a servir MCP en proceso; un
grafo escrito a mano aquí se desactualiza en silencio, así que ahora CI lo comprueba
(`crates are releasable`).

:::

## synapse-gateway {#synapse-gateway}

El gateway de LLM, y el tema de la mayor parte de esta documentación. La biblioteca, que se
importa como `synapse`, contiene el tipo `Gateway` y todo lo que hay detrás: el enrutamiento, los
tres carriles, los guardrails, los precios, el registro de costes y las métricas. El binario
`synapse-gateway` la envuelve en el servidor HTTP descrito en la [API HTTP](../reference/http-api.md).

Features de Cargo:

| Feature | Por defecto | Añade |
|---|---|---|
| `server` | Sí | El servidor HTTP de axum, los exportadores de Prometheus y OTLP, y `synapse-a2a`. |
| `ledger-sqlite` | Sí | El destino SQLite del registro de costes. |
| `ledger-postgres` | No | El destino Postgres del registro de costes. |
| `ledger-pubsub` | No | El destino Google Cloud Pub/Sub del registro de costes. |
| `ledger-sns` | No | El destino AWS SNS del registro de costes. |

Para embeber el gateway sin el servidor HTTP, desactiva las features por defecto; consulta
[Embeber Synapse como biblioteca](../guides/embedding-as-library.md).
[Pipeline de una petición](./request-pipeline.md) recorre el código fuente.

- crates.io: [synapse-gateway](https://crates.io/crates/synapse-gateway)
- docs.rs: [synapse-gateway](https://docs.rs/synapse-gateway)

## synapse-proxy {#synapse-proxy}

Un sidecar de proxy inverso guiado por configuración. Reenvía las peticiones a los upstreams
según el prefijo de path coincidente más largo, inyecta encabezados y campos del cuerpo estáticos
o derivados del contexto, ejecuta transformaciones de petición y de respuesta, y deja pasar las
respuestas con streaming. Sirve tres listeners: el plano de datos (`addr`, por defecto
`0.0.0.0:8787`), un listener de administración (`admin_addr`, por defecto `127.0.0.1:8788`) donde
`POST /internal/bind` y `DELETE /internal/bind` establecen y borran el contexto vinculado, y un
listener de métricas (`metrics_addr`, por defecto `0.0.0.0:9090`).

La biblioteca expone `ProxyBuilder`, para registrar transformaciones personalizadas, y reexporta
los tipos de `synapse-context` como `synapse_proxy::context`. Sus métricas están en el
[catálogo de métricas](../reference/metrics-catalogue.md#synapse-proxy), y
[Docker](../deployment/docker.md#run-the-proxy) muestra cómo ejecutar la imagen.

- crates.io: [synapse-proxy](https://crates.io/crates/synapse-proxy)
- docs.rs: [synapse-proxy](https://docs.rs/synapse-proxy)

## synapse-context {#synapse-context}

El almacén de contexto vinculado que comparten `synapse-proxy` y `synapse-mcp`. Un `ContextStore`
contiene un mapa **base** permanente de claves a valores, construido una vez al arrancar (el
proxy combina su configuración estática con las variables de entorno, y ganan las variables de
entorno), y como máximo un **overlay**, establecido en tiempo de ejecución con un tiempo de vida
opcional. `push` reemplaza el overlay, `clear` lo elimina y `resolve` devuelve un
`ResolvedContext`: la base con las claves del overlay por encima mientras el overlay está vigente.
Un overlay caducado se descarta la siguiente vez que se resuelve el almacén, así que el contexto
vuelve a la base sin ninguna tarea en segundo plano. Solo hay una vinculación activa a la vez,
por eso `synapse-mcp` admite una única identidad por proceso. El almacén vive en su propio crate
para que `synapse-proxy` y `synapse-mcp` puedan compartir el mismo tipo sin depender el uno del
otro, y `synapse-proxy` lo reexporta para que las rutas de importación existentes sigan
funcionando.

- crates.io: [synapse-context](https://crates.io/crates/synapse-context)
- docs.rs: [synapse-context](https://docs.rs/synapse-context)

## synapse-a2a {#synapse-a2a}

Un registro en memoria de agentes agent-to-agent (A2A). Proporciona el router de administración
(`POST /internal/a2a/agents`, `DELETE /internal/a2a/agents/{id}`), el router público (el
catálogo, las agent cards y la resolución) y la carga inicial desde `a2a.toml`, que descarga la
agent card de cada agente al arrancar. El registro solo admite inserciones: gana el primer
registro de un id. Las entradas pueden tener un tiempo de vida.

El binario del gateway crea un registro al arrancar e integra ambos routers en su listener de la
API; la [API HTTP](../reference/http-api.md#a2a-agent-registry) documenta los endpoints y
[Claves de configuración](../reference/configuration-keys.md#a2atoml), el archivo de carga
inicial.

- crates.io: [synapse-a2a](https://crates.io/crates/synapse-a2a)
- docs.rs: [synapse-a2a](https://docs.rs/synapse-a2a)

## synapse-mcp {#synapse-mcp}

Un gateway de Model Context Protocol (MCP) bajo demanda, construido sobre `rmcp` 2.2. Los
clientes hablan MCP sobre Streamable HTTP con `/mcp/{server}`, y el gateway reenvía cada llamada
al servidor MCP upstream registrado con ese nombre, añadiendo encabezados de identidad desde un
`ContextStore` compartido según sus reglas configuradas. Si falta una clave de contexto
obligatoria, la llamada falla antes de contactar con ningún upstream.

**También es el registro, no solo el gateway** —la parte que esta sección omitía—. Los
servidores se registran de tres maneras, no de una:

- el router de administración del operador (`POST /internal/mcp/servers`,
  `DELETE /internal/mcp/servers/{name}`), opcionalmente con un tiempo de vida;
- de forma declarativa, desde `config/mcp.toml` o un CRD `SynapseMcpServer`;
- **por un tenant, para sí mismo**, mediante las rutas de autoservicio que el gateway monta
  en su listener público: véase
  [Registración de autoservicio con alcance de tenant](../synapse-family/mcp/registration.md#self-service-registration).

Cada registración pertenece exactamente a un alcance —flota, tenant o tenant+workspace— y
resolver un nombre recorre esa cadena del más específico al más general, deteniéndose en la
primera fila que encuentra. Una lápida `Shadowed` o una pausa `Disabled` *cortan* ese
recorrido en vez de dejarlo pasar, de modo que a un tenant que eliminó o pausó un servidor
nunca se le sirve en silencio el del operador. Los tipos de alcance y visibilidad viven en
[`synapse-registration-store`](#synapse-registration-store), que también alberga el almacén
duradero que hay detrás.

El crate proporciona routers y un struct de métricas, no un binario: una aplicación monta
`mcp_gateway_router` y `mcp_admin_router` junto a sus propios listeners y le pasa el
`ContextStore` que comparte con la biblioteca del proxy. Sus métricas están en el
[catálogo de métricas](../reference/metrics-catalogue.md#synapse-mcp) y sus funcionalidades no
admitidas, en [Limitaciones](../reference/limitations-roadmap.md#synapse-mcp).

- crates.io: [synapse-mcp](https://crates.io/crates/synapse-mcp)
- docs.rs: [synapse-mcp](https://docs.rs/synapse-mcp)

## synapse-registration-store

El almacén duradero tras las registraciones MCP, y los tipos que le dan propietario a una
registración.

Define el trait `RegistrationStore` (`upsert`, `get`, `list_for_scope`, `list_all`,
`delete`, `delete_expired`), la `ScopedRegistration` en la que se decodifica una fila,
`McpScope` —el par `{tenant, workspace}` cuyos componentes ausentes significan «flota»— y
`Visibility`, donde `Shadowed` es una lápida de borrado y `Disabled` una pausa reversible.
Ambas *enmascaran* su alcance padre en vez de dejar pasar la resolución hacia él, que es la
propiedad que impide que a un tenant que borró o pausó un servidor se le sirva en silencio el
upstream del operador con las credenciales del operador.

El crate incluye un backend en memoria y, tras la feature `conformance`, la suite que todo
backend debe satisfacer: los mismos casos se ejecutan para las implementaciones en memoria,
SQLite y Postgres, así que un backend no puede discrepar en silencio de sus hermanos.
`synapse-gateway` alberga los dos backends duraderos, porque son dependencias `sqlx` suyas y
no de este crate.

- crates.io: [synapse-registration-store](https://crates.io/crates/synapse-registration-store)
- docs.rs: [synapse-registration-store](https://docs.rs/synapse-registration-store)

## synapse-identity

La identidad del llamante en el borde, como verificación y no como afirmación.

Cubre la verificación de par SPIFFE/mTLS (extraer y comparar un SAN `spiffe://` del
certificado del par), la comprobación de pruebas de posesión DPoP y la validación de tokens
OIDC. Qué hace el gateway con el resultado es asunto de `synapse-gateway` —véase
[`SYNAPSE_AUTH_MODE`](../synapse-family/mcp/security.md)—, pero la distinción que traza este
crate es la que sostiene todo lo demás: una identidad *verificada* puede ser una frontera de
aislamiento; una afirmada solo puede ser atribución.

`synapse-proxy` lo usa por la misma razón desde el otro lado: vincular una identidad que una
carga de trabajo en sandbox no pueda elegir exige primero establecer una que no pueda
falsificar.

- crates.io: [synapse-identity](https://crates.io/crates/synapse-identity)
- docs.rs: [synapse-identity](https://docs.rs/synapse-identity)

## synapse-task-store

El almacén duradero tras las tareas A2A: el trait `TaskStore`, los registros de tareas y
eventos, el modelo de arrendamiento que permite a una réplica reclamar una tarea sin que otra
la duplique y —como en `synapse-registration-store`— una suite de conformidad tras una
feature `conformance` que todos sus backends satisfacen. Véase
[Agentes ambientales](../overview/ambient-agents.md) para el ciclo de vida al que sirven
estos registros.

- crates.io: [synapse-task-store](https://crates.io/crates/synapse-task-store)
- docs.rs: [synapse-task-store](https://docs.rs/synapse-task-store)
