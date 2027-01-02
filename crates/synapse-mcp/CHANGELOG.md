# Changelog

## Unreleased

## 3.0.1

## 3.0.0

## 2.0.0

- **Added — `RegisteredUpstream.read_only`, carried through every mapping between the store and
  in-memory resolution (`registry`)**: forward through `entry_from`, back through
  `registration_at_scope`, into `deregister_scoped`'s tombstone, and stamped `false` by
  `fleet_registration`. **Nothing in this crate consults the field to make a dialling decision.**
  - The **tombstone copies it forward**, beside the `url`, `policy` and `headers` it already copies:
    that tombstone is the row a later reader sees and the one `hydrate` loads as the truth after a
    restart, so resetting the flag there would describe a server the tenant never registered.
  - `fleet_registration` stamps **`false`, and that is scoped out rather than overlooked**.
    `McpRegistration` is the operator-facing shape — the declarative `config/mcp.toml` seed, the k8s
    CRD overlay and the admin register route all build one — so giving it a `read_only` would mean
    changing the seed TOML schema, the CRD and two documentation surfaces too. The consequence: a
    caller that dials only `read_only` servers on a read-only turn reaches no fleet-seeded server at
    all. Conservative, and identical to the behaviour before the field existed.

- **Fixed — `POST /internal/mcp/servers` no longer reports a store outage as a malformed request (`admin`, `registry`)**:
  - On `main`, `McpRegistry::register_with_options` was a synchronous `pub fn` with no store and no
    I/O, returning `false` only for the three validation failures — so the admin route's
    `false → 400 Bad Request` mapping was correct. Making the method `async` and store-backed in
    this release gave `false` a second meaning without changing the mapping above it, so a durable
    write failure reported itself to the operator as a malformed request. A `400` is worse than a
    misleading success: it sends an operator to debug a payload that was fine.
  - Added `RegisterOutcome` (`Registered` / `Invalid` / `StoreUnavailable`) and
    `McpRegistry::register_with_options_detailed`, the registration counterpart of
    `DeregisterOutcome` and `deregister_scoped`. `register_with_options`' `bool` signature is
    unchanged (it is published API) and is now implemented over the detailed sibling, as
    `register_scoped` is too.
  - `POST /internal/mcp/servers` maps that outcome: `204` registered, `400` for a genuinely invalid
    `name`/`url`/`headers`, and **`503 Service Unavailable`** for a failed durable write — matching
    this route's own `DELETE` and the tenant-facing `POST /mcp/servers`. The handler's duplicate
    up-front validation was removed as part of the fix: it stood beside the registration rather than
    reading its answer, which is exactly why the mapping could not see the new failure mode.
    Validation still precedes all store I/O, inside `register_scoped`.
- **Fixed — `DELETE /internal/mcp/servers/{name}` no longer reports a store outage as a successful deregistration (`admin`)**:
  - The handler answered `204 No Content` unconditionally, because `McpRegistry::deregister`
    discards the `DeregisterOutcome`. With a durable `RegistrationStore` attached, a failed
    tombstone write leaves the row live and still routing traffic — so an operator deleting a
    server during a store outage was told it had succeeded. It now calls `deregister_scoped` at
    `McpScope::fleet()` itself and returns **`503 Service Unavailable`** for
    `DeregisterOutcome::StoreUnavailable`, matching the tenant-facing `DELETE /mcp/servers/{name}`,
    which has always reported that case as `503`. A name nobody registered still answers `204`, as
    this route has always done. `McpRegistry::deregister`'s own signature is unchanged: it is
    public API that predates the store and external consumers depend on it.
- **Breaking (library): wall-clock expiry and `async` mutation on `McpRegistry` (`registry`)**:
  - `RegisteredUpstream`'s `expires_at` changed from `Option<std::time::Instant>` to
    `Option<chrono::DateTime<Utc>>`, so a registration's expiry can round-trip through a durable
    store. The `*_at` test seams change with it: `McpRegistry::resolve_at`, `get_at`, and `list_at`
    now take `DateTime<Utc>` where they took `Instant`.
  - `McpRegistry::register`, `register_with_options`, and `deregister` are now `async`, because they
    write through to an attached `RegistrationStore` before mutating memory. Call sites must
    `.await` them. `reconcile_declarative` stays synchronous and store-free: GitOps config is
    already its own durable source of truth.
  - `McpRegistry::deregister` (and so `DELETE /internal/mcp/servers/{name}`) now tombstones the
    fleet-scoped row rather than erasing it. The fleet scope has no parent to fall through to, so a
    tombstoned fleet row is indistinguishable from an absent one through every read method on the
    type — but with a store attached the deletion is now durable instead of being undone by the next
    hydration.
- **Tenant-scoped registrations with optional durable backing (`registry`)**:
  - Added scope-keyed `McpRegistry::register_scoped` and `deregister_scoped`, and the scope-aware
    reads `resolve_scoped_at`, `resolve_scoped_detailed_at`, and `list_scoped_at`. Resolution walks
    a scope's ancestor chain most-specific-first (workspace → tenant → fleet) and the first row
    found at any level ends the walk. The pre-existing fleet-only API is implemented in terms of
    the scoped one at `McpScope::fleet()`.
  - A deregistration writes a `Visibility::Shadowed` **tombstone** rather than deleting the row, and
    a tombstone terminates the ancestor walk instead of falling through to the parent scope — so a
    tenant that removes its own registration is never silently routed to a differently credentialed
    parent-scope upstream of the same name. The change is one-way: `register_scoped` with
    `Visibility::Visible` replaces a tombstone, but nothing restores inheritance. Tombstones are
    persisted with `expires_at: None` and are never pruned by expiry.
  - Added `DeregisterOutcome` (`Tombstoned` / `NotRegistered` / `StoreUnavailable`), returned by
    `deregister_scoped`, so a caller answering a client can tell "nothing was registered at your
    scope" from "the durable write failed and the registration is still live". `NotRegistered`
    deliberately also covers a name that resolves only because an **ancestor** scope registered it.
  - Added `ResolvedRegistration` (`origin` + `upstream`), returned by
    `resolve_scoped_detailed_at`, reporting which level of the chain the entry was found at — what a
    caller needs in order to treat its own registration differently from one it merely inherits.
  - Added `McpRegistry::with_store` (attach an `Arc<dyn RegistrationStore>`) and
    `McpRegistry::hydrate` (load every persisted row back into memory, to be called once at boot
    before the first `reconcile_declarative`). Writes are write-through, never write-behind: a
    failed store write leaves memory unchanged. `McpRegistry::new` keeps the store `None`, so a
    storeless registry — including the standalone loopback router — is unchanged.
  - Added `McpRegistry::resync` — the same unscoped read applied to a map that is already in use,
    so a registration made on another replica becomes visible **without restarting this one**
    (`synapse-gateway` drives it from `SYNAPSE_REGISTRY_RESYNC_SECS`). Unlike `hydrate` it merges
    rather than loads: it leaves a declarative fleet row in place (that invariant is held at boot
    only by `hydrate`-then-`reconcile_declarative` ordering, which a re-read would otherwise
    undo), leaves a write this replica made while the read was in flight in place — a tombstone
    included — keeps a masking row whatever its `expires_at`, and removes nothing, since a row
    absent from a capped, row-skipping read is not evidence it is gone. Convergence is therefore
    eventual, with the same last-writer-wins contract `register_scoped` already documents.
  - Added `McpRegistry::register_scoped_detailed`, returning the same three-way `RegisterOutcome`
    (`Registered` / `Invalid` / `StoreUnavailable`) that `register_with_options_detailed` does, so a
    caller answering a client can tell a rejected payload from a store outage without re-deriving it
    from a pre-check it maintains beside the registration. `register_scoped`'s `bool` is unchanged
    and is implemented over it.
  - Added `McpRegistry::registration_at_scope` — a **scope-exact** read that returns the row at one
    `(scope, name)` without walking the ancestor chain, and, unlike every resolving read, **can see
    a masking row**. It is what makes a paused registration readable and updatable at all: a
    `Visibility::Disabled` row terminates the ancestor walk with `None`, so `resolve_scoped_at` and
    `resolve_scoped_detailed_at` report the very row an update exists to rotate a credential on as
    absent.
  - **`Visibility::Disabled` is honoured everywhere masking is.** It terminates the ancestor walk
    exactly as a tombstone does, so a paused registration does not fall through to a differently
    credentialed parent-scope row of the same name; `list_scoped_at` omits it, because the catalog
    resolves each candidate name and a masking row resolves to nothing; and `hydrate`/`resync`
    retain it whatever its `expires_at`, through the shared `Visibility::is_expiry_exempt`, for the
    same reason the store's own sweep does. Unlike a tombstone it keeps `url`, `policy` and
    `headers`, so an `upsert` back to `Visible` restores a working server without the caller
    re-supplying the credential.
  - Re-exported `synapse_registration_store`'s `RegistrationSource`; `McpScope`,
    `ScopedRegistration`, and `Visibility` come from that crate directly.
- **Declarative hot-reload reconciliation & header expansion (`registry`, `seed`)**:
  - Added `RegistrationSource` (`Runtime` vs `Declarative`, exposed on `RegisteredUpstream::source`) and `McpRegistry::reconcile_declarative` to atomically add, replace, and prune declarative upstream servers under a single write lock while leaving runtime `/internal/mcp/servers` registrations intact.
  - Added `build_seed_registrations` (building validated `McpRegistration` entries without mutating `McpRegistry`) and `expand_headers_with_env` (reusable `${ENV_VAR}` outbound header expansion with `$${LITERAL}` escaping and header validation for both `mcp.toml` and `SynapseMcpServer` CRDs).
- **Governance metadata, validation helpers, and admin hardening (`registry`, `admin`)**:
  - Added `is_valid_server_name` (`1..=128` ASCII `[A-Za-z0-9._-]` bytes, rejecting `.` and `..`), `validate_upstream_url` (`http://` or `https://` with non-empty host, rejecting userinfo, fragments, control/whitespace characters, and backslashes), and `validate_outbound_headers` (rejecting CR/LF and invalid HTTP header names/values without echoing secret values in errors).
  - Extended `RegisteredUpstream` with optional normalized `policy: Option<String>` and outbound `headers: HashMap<String, String>`, and added `McpRegistration` (`name`, `url`, `ttl`, `policy`, `headers`) with secret-redacted `Debug` formatting on both structs and `RegisterServerRequest`.
  - Added `McpRegistry::register_with_options`, `get` / `get_at`, and `list` / `list_at` (lazily sweeping expired entries while preserving existing `register` and `resolve` / `resolve_at` signatures).
  - Extended `POST /internal/mcp/servers` (`RegisterServerRequest`) with optional `policy` and `headers`, returning `400 Bad Request` when `name`, `url`, or `headers` fail validation.
- **Boot-time static TOML seeding (`seed`)**:
  - Added `McpSeedFile`, `McpSeedServer`, `parse_seed_toml_with_env`, `parse_seed_toml`, `seed_servers`, `seed_from_path_with_env`, and `seed_from_path` for loading `[[mcp_servers]]` from `mcp.toml` with `${ENV_VAR}` header credential expansion (`$${LITERAL}` escaping for literal `${...}`, failing fast when a referenced environment variable is unset or empty).

## 1.0.0

- Relicensed from AGPL-3.0-only to MPL-2.0 (Mozilla Public License 2.0).

## 0.1.4


## 0.1.3

- Bound upstream MCP connect, `list_tools`, and `call_tool` with a 30s timeout; return a stable `upstream MCP call timed out` error instead of hanging the sandbox-facing SSE stream.

## 0.1.2


## 0.1.1


## 0.1.0

- Initial release. On-demand MCP gateway for the `synapse-proxy` sandbox broker: transparent per-server routing over Streamable HTTP, a TTL-scoped upstream registry with admin routes, and per-session tenant-identity injection driven by a generic `McpGatewayConfig` (context-key → header mapping) resolved from the shared `ContextStore`. Loopback-only with DNS-rebinding protection.
