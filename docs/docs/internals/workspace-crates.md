---
sidebar_position: 2
title: Workspace crates
description: The eight crates in the Synapse Cargo workspace, what each one does, how they depend on each other, and which are published.
---

Synapse is one Cargo workspace with eight crates under `crates/`. All use the 2021 edition
and are licensed MPL-2.0. Versions on this page are the ones in each crate's `Cargo.toml` on
`main`.

| Crate | Version | Library name | Binary | Docker image | On crates.io |
|---|---|---|---|---|---|
| [`synapse-gateway`](#synapse-gateway) | 3.0.2 | `synapse` | `synapse-gateway` | `sustentabilitas/synapse-gateway` | Yes |
| [`synapse-proxy`](#synapse-proxy) | 1.0.3 | `synapse_proxy` | `synapse-proxy` | `sustentabilitas/synapse-proxy` | Yes |
| [`synapse-context`](#synapse-context) | 2.0.0 | `synapse_context` | — | — | Yes |
| [`synapse-a2a`](#synapse-a2a) | 2.0.0 | `synapse_a2a` | — | — | Yes |
| [`synapse-mcp`](#synapse-mcp) | 3.0.0 | `synapse_mcp` | — | — | Yes |
| [`synapse-registration-store`](#synapse-registration-store) | 1.0.0 | `synapse_registration_store` | — | — | **Not yet** |
| [`synapse-identity`](#synapse-identity) | 1.0.0 | `synapse_identity` | — | — | **Not yet** |
| [`synapse-task-store`](#synapse-task-store) | 1.0.0 | `synapse_task_store` | — | — | **Not yet** |

An earlier revision of this page said "All five are published to crates.io". Both halves of
that stopped being true: there are eight crates, and the three newest have never been
published — which is why `synapse-gateway 3.0.1` and `synapse-mcp 3.0.0` both failed their
crates.io job while their Docker images published fine. See
[Dependencies between the crates](#dependencies-between-the-crates) for why an unpublished
leaf blocks its dependents.

## Dependencies between the crates

```text
synapse-gateway ──► synapse-a2a, synapse-identity, synapse-mcp,
                    synapse-registration-store, synapse-task-store

synapse-mcp     ──► synapse-context, synapse-registration-store

synapse-proxy   ──► synapse-context, synapse-identity
```

The gateway and the proxy still don't depend on each other. `synapse-a2a`,
`synapse-context`, `synapse-identity`, `synapse-registration-store` and
`synapse-task-store` have no workspace dependencies of their own, so they are the leaves.

:::note[This list is derived, not hand-maintained]

Run `scripts/publish-order.py` to print it from the manifests. It is also the crates.io
publish order, and that is not cosmetic: `cargo publish` resolves a `{ path, version }`
dependency from the **registry**, so an unpublished workspace crate makes every dependent
unpublishable, and cargo names only the first one missing. An earlier revision of this page
said "Nothing in the workspace depends on `synapse-mcp`", which stopped being true when the
gateway took its MCP surface in-process; a hand-written graph here drifts silently, so CI
now checks it (`crates are releasable`).

:::

## synapse-gateway

The LLM gateway, and the subject of most of this documentation. The library, imported as
`synapse`, contains the `Gateway` type and everything behind it: routing, the three lanes,
guardrails, pricing, the ledger and the metrics. The `synapse-gateway` binary wraps it in the
HTTP server described in the [HTTP API](../reference/http-api.md).

Cargo features:

| Feature | Default | Adds |
|---|---|---|
| `server` | Yes | The axum HTTP server, the Prometheus and OTLP exporters, and `synapse-a2a`. |
| `ledger-sqlite` | Yes | The SQLite ledger sink. |
| `ledger-postgres` | No | The Postgres ledger sink. |
| `ledger-pubsub` | No | The Google Cloud Pub/Sub ledger sink. |
| `ledger-sns` | No | The AWS SNS ledger sink. |

To embed the gateway without the HTTP server, turn off the default features; see
[Embedding Synapse as a library](../guides/embedding-as-library.md).
[Request pipeline](./request-pipeline.md) walks through the source.

- crates.io: [synapse-gateway](https://crates.io/crates/synapse-gateway)
- docs.rs: [synapse-gateway](https://docs.rs/synapse-gateway)

## synapse-proxy

A config-driven reverse-proxy sidecar. It forwards requests to upstreams by longest matching
path prefix, injects static or context-derived headers and body fields, runs request and
response transforms, and passes streaming responses through. It serves three listeners: the
data plane (`addr`, default `0.0.0.0:8787`), an admin listener (`admin_addr`, default
`127.0.0.1:8788`) where `POST /internal/bind` and `DELETE /internal/bind` push and clear the
bound context, and a metrics listener (`metrics_addr`, default `0.0.0.0:9090`).

The library exposes `ProxyBuilder`, for registering custom transforms, and re-exports
`synapse-context`'s types as `synapse_proxy::context`. Its metrics are in the
[metrics catalogue](../reference/metrics-catalogue.md#synapse-proxy), and
[Docker](../deployment/docker.md#run-the-proxy) shows how to run the image.

- crates.io: [synapse-proxy](https://crates.io/crates/synapse-proxy)
- docs.rs: [synapse-proxy](https://docs.rs/synapse-proxy)

## synapse-context

The bound-context store that `synapse-proxy` and `synapse-mcp` share. A `ContextStore` holds a
permanent **base** map of keys to values, built once at startup (the proxy merges its static
configuration with environment variables, the environment winning), and at most one
**overlay**, pushed at runtime with an optional time to live. `push` replaces the overlay,
`clear` removes it, and `resolve` returns a `ResolvedContext`: the base with the overlay's keys
on top while the overlay is live. An expired overlay is dropped the next time the store is
resolved, so the context reverts to the base without a background task. Only one binding is
active at a time, which is why `synapse-mcp` supports a single identity per process. The store
lives in its own crate so that `synapse-proxy` and `synapse-mcp` can share the same type
without depending on each other, and `synapse-proxy` re-exports it so existing import paths
keep working.

- crates.io: [synapse-context](https://crates.io/crates/synapse-context)
- docs.rs: [synapse-context](https://docs.rs/synapse-context)

## synapse-a2a

An in-memory registry of agent-to-agent (A2A) agents. It provides the admin router
(`POST /internal/a2a/agents`, `DELETE /internal/a2a/agents/{id}`), the public router (the
catalogue, agent cards and resolve), and the `a2a.toml` seeding that fetches each agent's card
at startup. Registration is insert-only: the first registration of an id wins. Entries can
carry a time to live.

The gateway binary creates one registry at startup and merges both routers into its API
listener; the [HTTP API](../reference/http-api.md#a2a-agent-registry) documents the endpoints
and [Configuration keys](../reference/configuration-keys.md#a2atoml) the seed file.

- crates.io: [synapse-a2a](https://crates.io/crates/synapse-a2a)
- docs.rs: [synapse-a2a](https://docs.rs/synapse-a2a)

## synapse-mcp

An on-demand Model Context Protocol (MCP) gateway, built on `rmcp` 2.2. Clients speak MCP over
Streamable HTTP to `/mcp/{server}`, and the gateway forwards each call to the upstream MCP
server registered under that name, adding identity headers from a shared `ContextStore`
according to its configured rules. A required context key that is missing fails the call before
any upstream is contacted.

**It is also the registry, not only the gateway** — the part this section used to omit.
Servers are registered three ways, not one:

- the operator admin router (`POST /internal/mcp/servers`,
  `DELETE /internal/mcp/servers/{name}`), optionally with a time to live;
- declaratively, from `config/mcp.toml` or a `SynapseMcpServer` CRD;
- **by a tenant, for itself**, over the self-service routes the gateway mounts on its public
  listener — see
  [Tenant-scoped self-service registration](../synapse-family/mcp/registration.md#self-service-registration).

Every registration is owned by exactly one scope — fleet, tenant, or tenant+workspace — and
resolving a name walks that chain most-specific-first, stopping at the first row it finds.
A `Shadowed` tombstone or a `Disabled` pause *terminates* that walk rather than falling
through, so a tenant that removed or paused a server is never silently served the operator's
one instead. The scope and visibility types live in
[`synapse-registration-store`](#synapse-registration-store), which also holds the durable
store behind them.

The crate provides routers and a metrics struct, not a binary: an application mounts
`mcp_gateway_router` and `mcp_admin_router` next to its own listeners and passes in the
`ContextStore` it shares with the proxy library. Its metrics are in the
[metrics catalogue](../reference/metrics-catalogue.md#synapse-mcp) and its unsupported features
in [Limitations](../reference/limitations-roadmap.md#synapse-mcp).

- crates.io: [synapse-mcp](https://crates.io/crates/synapse-mcp)
- docs.rs: [synapse-mcp](https://docs.rs/synapse-mcp)

## synapse-registration-store

The durable store behind MCP registrations, and the types that give a registration an owner.

It defines the `RegistrationStore` trait (`upsert`, `get`, `list_for_scope`, `list_all`,
`delete`, `delete_expired`), the `ScopedRegistration` a row decodes into, `McpScope` — the
`{tenant, workspace}` pair whose absent components mean "fleet" — and `Visibility`, where
`Shadowed` is a deletion tombstone and `Disabled` a reversible pause. Both of those *mask*
their parent scope rather than falling through to it, which is the property that stops a
tenant who deleted or paused a server from being silently re-pointed at the operator's
upstream with the operator's credentials.

The crate ships an in-memory backend and, behind the `conformance` feature, the suite every
backend is proven against — the same cases run for the in-memory, SQLite and Postgres
implementations, so a backend cannot quietly disagree with its siblings. `synapse-gateway`
holds the two durable backends, because they are its `sqlx` dependencies rather than this
crate's.

- crates.io: [synapse-registration-store](https://crates.io/crates/synapse-registration-store)
- docs.rs: [synapse-registration-store](https://docs.rs/synapse-registration-store)

## synapse-identity

Caller identity at the edge, as verification rather than assertion.

It covers SPIFFE/mTLS peer verification (extracting and matching a `spiffe://` SAN from the
peer certificate), DPoP proof-of-possession checking, and OIDC token validation. What the
gateway does with the result is `synapse-gateway`'s concern — see
[`SYNAPSE_AUTH_MODE`](../synapse-family/mcp/security.md) — but the distinction this crate
draws is the one everything else rests on: a *verified* identity can be an isolation
boundary, an asserted one can only be attribution.

`synapse-proxy` uses it for the same reason from the other direction: binding an identity a
sandboxed workload cannot choose requires first establishing one it cannot forge.

- crates.io: [synapse-identity](https://crates.io/crates/synapse-identity)
- docs.rs: [synapse-identity](https://docs.rs/synapse-identity)

## synapse-task-store

The durable store behind A2A tasks: the `TaskStore` trait, task and event records, the lease
model that lets one replica claim a task without another duplicating it, and — as with
`synapse-registration-store` — a conformance suite behind a `conformance` feature that every
backend satisfies. See [Ambient agents](../overview/ambient-agents.md) for the lifecycle
these records serve.

- crates.io: [synapse-task-store](https://crates.io/crates/synapse-task-store)
- docs.rs: [synapse-task-store](https://docs.rs/synapse-task-store)
