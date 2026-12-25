# Changelog

## Unreleased

- Add `RegistrationSource` (`Runtime` vs `Declarative`), `A2aRegistry::reconcile_declarative` (atomically adding, updating, and pruning declarative entries under a single write lock while preserving runtime `POST /internal/a2a/agents` registrations), and `build_seed_registrations` (validating agent IDs and fetching/parsing cards all-or-nothing without mutating an `A2aRegistry`) for zero-downtime hot-reload and Kubernetes CRD reconciliation.
- Add optional `policy: Option<String>` guardrail metadata field to `RegisterA2aAgentRequest`, `A2aSeedAgent`, `A2aRegistration`, and `RegisteredA2aAgent` (whitespace-trimmed; omitted from public catalog, card, and resolve responses).
- Validate agent identifiers via `is_valid_agent_id` (`1..=128` ASCII `[A-Za-z0-9._-]` bytes, rejecting `.` and `..`) across `parse_seed_toml` / `seed_from_path` (returns `Err`), `A2aRegistry::try_register` (returns `false`), `POST /internal/a2a/agents` (`400 Bad Request`), and `seed_agents` (skips with warning).
- Add `a2a_public_router_with_options`, `A2aPublicOptions`, `A2aHttpsExtension`, and `validate_public_base_url` to rewrite discovery `endpoint_url`, `card_url`, and `card["url"]` to `{base}/a2a/agents/{id}` (using a configured `public_base_url` or a strictly validated `Host` header and TLS scheme), while keeping `a2a_public_router` unchanged.
- **Breaking (library):** `A2aRegistration`, `RegisteredA2aAgent`, `A2aSeedAgent`, and `RegisterA2aAgentRequest` have a new public `policy: Option<String>` field, and `RegisteredA2aAgent` has a new public `source: RegistrationSource` field. Rust library callers constructing struct literals of these types must set them.
- Add `declare_task_capabilities: bool` to `A2aPublicOptions` (default `false`): when `true`, served agent cards declare `capabilities.pushNotifications`/`capabilities.stateTransitionHistory` so a conformant A2A client will call `tasks/pushNotificationConfig/set` and `tasks/resubscribe` against `synapse-gateway`'s own `Broker` mode, which genuinely provides both regardless of the upstream agent.
- Add `requires_approval: bool` to `RegisteredA2aAgent`, `A2aRegistration`, `A2aSeedAgent`, and `RegisterA2aAgentRequest` (the `SynapseA2aAgent.spec.requiresApproval` CRD field): every call to such an agent is parked for human approval independent of any guardrail content match.
- **Breaking (library):** `A2aPublicOptions` has a new public `declare_task_capabilities: bool` field, and `RegisteredA2aAgent`, `A2aRegistration`, `A2aSeedAgent`, and `RegisterA2aAgentRequest` each have a new public `requires_approval: bool` field. Rust library callers constructing struct literals of these types must set them.

## 1.0.0

## 0.2.3

- Relicensed from AGPL-3.0-only to MPL-2.0 (Mozilla Public License 2.0).

## 0.2.2

- Soft-skip A2A seed agents whose `card_url` is unreachable or invalid after retries (warn + continue). Prevents CrashLoop deadlock when a peer agent is still booting.

## 0.2.1

## 0.2.0

- Static seed from `[[a2a_agents]]` TOML (`seed_from_path`); cards fetched from `card_url` at boot with retry.
- **Breaking:** registration is insert-only (first-writer-wins). Duplicate `POST` / seed id no longer hot-swaps; returns success and keeps the first entry.
- **Breaking:** `try_register` takes `A2aRegistration` instead of many positional arguments.

## 0.1.0

- Initial A2A agent registry: admin register/deregister, public catalog/card/resolve, in-memory TTL registry.
