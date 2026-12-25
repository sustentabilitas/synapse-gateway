---
sidebar_position: 4
title: Ambient agents
description: How Synapse turns an external impulse into a durable, governed A2A task — the lifecycle, the human-in-the-loop interactions, the lease model, persistence, and what this gateway deliberately does not do.
---

An **ambient agent** is one that starts work from an event rather than a chat turn: a webhook,
a queue message, a schedule. The term gets used two different ways in current industry writing.
Some enterprise-gateway material uses "ambient" for agents that sit in the data plane and act on
traffic already in flight — closer to a mesh sidecar than to an agent. LangChain's ambient-agents
work uses it for the opposite shape: an agent triggered by an event, that then runs long enough,
and unattended enough, to need its own durability, resumability, and a way to put a human in the
loop. **Synapse implements the second sense.** It does not intercept or rewrite traffic on an
agent's behalf outside of the [A2A proxy](../synapse-family/a2a/overview.md) surface it already
owns; what it adds is a durable record of a task, a replayable log of what happened to it, and a
gate a human can hold it at.

## From impulse to terminal state {#from-impulse-to-terminal-state}

An impulse is a `message/send` (or a streaming equivalent) carrying no task id. Synapse mints one
only after that call has cleared every admission check — a rejected or rate-limited call leaves no
row behind, because nothing was actually brokered:

```text
impulse (message/send, no task id)
  │
  ▼
identity → access policy → quota lease → guardrail lane     (see "Where governance sits," below)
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

Outside this diagram, three broker-owned transitions apply at any non-terminal state: a guardrail
`block` verdict or a quota rejection on an *ordinary* (non-approval) call both go straight to
`Rejected`; a client or admin `tasks/cancel` goes to `Canceled`; and an upstream that stays
unreachable past Synapse's retry budget goes to `Failed` with `failure_reason = "upstream_unavailable"`.
A fourth, `lease_expired`, belongs to the reaper and is covered under
[Durability and the lease model](#durability-and-the-lease-model) — it is narrower than "any
abandoned task," and that distinction matters enough to get its own section.

Note what is missing from the top of the diagram: there is no HTTP route that creates a task.
Task creation is a Rust API (`TaskBroker::create`) that `message/send` happens to be the first
caller of. That is deliberate — see [Not yet built](#not-yet-built-the-trigger-plane).

## Where governance sits on that flow {#where-governance-sits}

Every control an operator configures elsewhere in this documentation runs on the same request
before a task is created or continued, in a fixed order — the same order the
[quotas guide](../configuration/quotas-and-rate-limiting.md#pipeline-execution-order) documents
for every surface, A2A included:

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

A task's `traceparent` is captured at creation and carried on every later frame, so a trace tool
can follow one impulse from the inbound request through every continuation and the eventual
dispatch call. The cost-ledger row and the quota lease are both per-call, not per-task: a long-
running task that spans many continuations and one dispatched approval accrues several ledger rows
and several quota acquisitions over its lifetime, not one.

## Human-in-the-loop: Notify, Question, Review {#human-in-the-loop}

Human-in-the-loop here is three distinct interactions, not one, each with its own A2A
representation:

| Interaction | A2A representation | Blocking? | Origin |
|---|---|---|---|
| **Question** | `input-required`; caller answers with `message/send` carrying the task id | yes | upstream agent |
| **Review** | `input-required` + approval artifact; an operator resolves it on the admin router | yes | gateway guardrail policy or `requiresApproval` |
| **Notify** | event appended to the log, delivered by push; no state change | no | gateway guardrail policy |

**Question** needs no new surface: an upstream agent emits `input-required`, Synapse records it,
and the caller resumes with an ordinary `message/send` against the same task id.

**Review** is the gateway's own addition. A guardrail scanner configured with `action = "approve"`,
or an agent registered with `requiresApproval: true`, parks the request instead of forwarding it:
the original JSON-RPC body is stored, the task moves to `input-required`, and the caller gets back
one `Task` (or one `TaskStatusUpdateEvent` frame, for a streaming call) carrying an approval
artifact — the stream then closes cleanly without `final: true`, because the task itself is not
terminal. **Only action-risk scanners may park**: `data_exfil`, `isolation_bypass`, `role_override`,
and `ban_substrings`. `secrets` and `pii` are refused `action = "approve"` at boot, because parking
persists the exact payload a scanner just flagged to the task store — and a flagged credential must
never land there. The validation that enforces this is not symmetric between the two scanner kinds.
Every `secrets` pattern hardcodes `Severity::Block`, so a *bare* `secrets` scanner — no action set —
already resolves to `block` and is safe alongside an approving scanner in the same policy; validation
lets it pass. `pii` is not uniform: a checksum-validated match (credit card via Luhn, IBAN via mod-97)
is `Block`, but a shape-only match (email, phone — nothing to checksum) is `Severity::Warn`, which an
unset action resolves to `log` — so a bare `pii` scanner is *not* safe, and fails validation at boot.
The one way `secrets` can fail the same check is an *explicit* override: setting it to `log` or
`notify` neuters its own hardcoded-`Block` default and leaves a flagged credential un-blocked and
un-masked, which fails validation for the same reason a bare `pii` scanner does.

Resolution happens on the admin router, tenant-scoped:

```text
POST /internal/tasks/{id}/approve    { "note": "...", "message": { ... } }
POST /internal/tasks/{id}/reject     { "note": "..." }
```

An optional `message` on `approve` replaces the parked request before it is sent upstream — an
operator correcting an action, not only accepting or refusing it — and that replacement is
re-screened through the same guardrail policy before dispatch, so editing past the gate is not an
option. These routes are mounted on whichever admin router this process runs, exactly like
every other admin route — but **configuring a parking scanner or `requiresApproval` while the
admin router stays on its dedicated listener is a boot failure**, not a silently unauthenticated
route: an approval gate is refused outright rather than served unauthenticated, and
`SYNAPSE_ADMIN_ADDR=shared` is what lets it inherit the same `GatewayAuth` every other `shared`
admin route gets. Without any scanner or agent actually configured to park, nothing forces
`SYNAPSE_ADMIN_ADDR=shared`, and these routes keep the same dedicated-listener trust model as
`/internal/reload` — a legacy `x-synapse-*` header fallback, not cryptographic verification.
Authentication for the dedicated listener itself is explicitly out of scope for this project.
Approvals are tenant-scoped, and an unknown task id or one belonging to another tenant both
return `404`, never `403` — a cross-tenant probe must not learn that a task exists.

A parked approval that nobody resolves expires at `SYNAPSE_TASKS_APPROVAL_TTL_SECS` (default
86 400s / 24h) into `Rejected`, `failure_reason = "approval_expired"`. An approval that *is* granted
is not yet done: `dispatch.rs` runs a background worker that claims the task's lease, performs the
upstream call, and resumes brokering — nobody is holding the original request open hours later, so
push notification, `tasks/get`, or `tasks/resubscribe` are how the caller eventually learns the
outcome. That worker re-checks quota immediately before the call, and a denial there is a distinct
outcome from an ordinary pre-approval quota rejection: `Rejected`, `failure_reason =
"quota_after_approval"`. **Approval is never a route around a spend ceiling** — the separate
failure reason exists so that is diagnosable rather than looking like a bug.

Between "approved" and "the worker actually claims it," the task sits in `input-required` with its
parked request already consumed. The inbox listing (`GET /internal/tasks`, filterable by state and
agent, carrying each row's approval artifact inline) cannot tell these two `input-required` rows
apart by state alone, but it does not conflate them either: a row still genuinely awaiting a
decision carries its approval artifact; an approved-but-not-yet-dispatched row reports
`"artifact": null`, because the parked row behind it is gone. A second `approve` or `reject` call
on that same id returns `already_resolved` rather than re-running anything.

**Notify** is the cheap half: a guardrail scanner can be configured with `action = "notify"` to
forward the request unchanged while appending a notification event to the task's log and
delivering it to any registered push target — no parking, no payload storage, no state change.
Because it never persists the matched content, it carries none of the `secrets`/`pii` restriction
above.

## Durability and the lease model {#durability-and-the-lease-model}

What survives a restart is exactly what the task store holds: the task record, its event log, and
any push-notification configs. A replica that dies and comes back (or a different replica that
picks up the next request) reads the same rows; nothing about a task's history lives only in one
process's memory. A **second replica** serving a continuation on a task whose live upstream stream
is owned by a different replica does not connect upstream itself — it tails the store, polling at
`SYNAPSE_TASKS_TAIL_POLL_MS` (default 250ms) until a terminal event or the client disconnects.

**The lease has three owners, distinguishable by the `lease_owner` column's prefix** — this is the
whole reason replica identity (`HOSTNAME`, falling back to a random id for a bare process) exists
at all:

- `dispatch-<replica>` — the background worker performing an approved action.
- `live-<replica>` — the live request path brokering a client's own call.
- `reap-<replica>` — the reaper recovering a presumed-dead replica's task.

The dispatcher and the reaper treat the lease as **authoritative**: on a conflict, they defer and
wait for the next sweep. The live request path treats it as **advisory**: it logs a warning naming
the current holder, increments `synapse_a2a_task_lease_contention_total`, and still proceeds with
the client's own call — failing a legitimate request because a 30-second background sweep happens
to hold the lease would be worse than the contention it risks. The honest consequence is that a
client request and a background dispatch *can* both be in flight on one task at once; the lease
makes that visible and countable, not impossible.

The heartbeat that keeps a held lease alive renews on `SYNAPSE_TASKS_HEARTBEAT_SECS` (default 10s)
— but clamped to at most a third of `SYNAPSE_TASKS_LEASE_TTL_SECS` (default 30s), so setting it
longer than that has no effect.

**What the reaper actually recovers is narrower than "abandoned tasks."** It only ever looks at
rows that are both non-terminal *and* currently carry an expired lease. A stream that ends cleanly
— the client disconnects, the upstream call returns EOF, a panic unwinds — releases its lease on
the way out rather than leaving it to expire, so a task left non-terminal by a replica that
*survived* becomes unleased, not leased-and-expired, and is permanently invisible to the reaper
from that point on. The reaper's real reach is the crash subset only: a replica that died while
still holding the lease. When it acts, it transitions the task to `Failed` with
`failure_reason = "lease_expired"`. Related, and currently unbounded: a task that reaches `Working` and is
never continued, and whose replica never crashed, simply stays `Working` forever — nothing in the
tree sweeps it. `SYNAPSE_TASKS_EVENT_RETENTION_SECS` exists as a setting, but no background job in
this codebase currently reads it to delete anything; treat it as reserved, not enforced, today.

A task can also be marked **`degraded`** without changing its reported state — a diagnostic flag,
independent of `state`, set when the broker's record of what actually happened may be incomplete:
an upstream frame whose state could not be parsed, an event-log append that failed in `Broker` mode,
or a `tasks/cancel` whose upstream confirmation timed out. `tasks/get` and `tasks/resubscribe`
report `degraded` honestly rather than presenting a state the gateway cannot actually back.

One more lease-adjacent caveat worth stating plainly: push-notification delivery re-resolves and
pins its target's address on every attempt, and refuses private, loopback, link-local, and
shared-address-space/CGNAT ranges (`100.64.0.0/10`) as an SSRF guard. A webhook target on a
Tailscale or other CGNAT-range address will be refused for that reason, not a networking fault —
`SYNAPSE_TASKS_PUSH_ALLOWLIST` is the escape hatch for a deployment that needs one.

## Persistence: the store contract {#persistence}

Everything above is implemented against one trait, `TaskStore`, with a backend selected by
`SYNAPSE_TASKS_BACKEND` (`sqlite` or `postgres` today) rather than fanned out in code. The trait's
value is not the interface — it is the **conformance suite**
(`synapse_task_store::conformance::run_conformance_suite`) that proves a backend actually upholds
five guarantees:

1. **Monotonic, gapless sequence numbers** — `append_event` returns a `seq` that is strictly
   increasing per task, with no gaps and no reuse, even under concurrent appends.
2. **Compare-and-swap leases** — `claim_lease` never silently overwrites a live holder; a lost race
   is a reported `Conflict`, never a double claim.
3. **Terminal-state immutability** — the backend itself refuses a transition out of a terminal
   state, not merely a caller-side check.
4. **Read-your-writes** — an event that successfully appended is immediately visible to the next
   read, which is what makes `Broker` mode's replay guarantee real.
5. **Atomic park-and-transition** — parking a request and moving the task to `input-required`
   happen as one indivisible operation.

Anyone adding a backend — in-tree or third-party — is expected to run this suite against a fresh
store and pass every case; it is the actual contract, not the trait signatures alone. The in-tree
SQLite backend's conformance test runs in CI, in a dedicated job that builds and tests the
`tasks-sqlite` feature on every push and pull request; the Postgres backend's equivalent test is
gated on a live database (`SYNAPSE_TEST_POSTGRES_DSN`) that CI does not provide, so its
correctness currently rests on the SQL being safe by construction (row-level locking) rather than
on an observed passing run.

## What Synapse is not {#what-synapse-is-not}

This is the boundary readers most often get wrong, so it is worth stating directly:

- **Synapse does not run the agent loop.** It brokers calls to agents that run elsewhere; the
  reasoning, tool use, and planning inside a single agent turn are not this gateway's concern — this
  gateway has no component that executes an agent's internal reasoning steps.
- **Synapse does not hold agent memory.** It persists task *state* — what happened, in what order,
  waiting on what — not a namespaced store an agent reads back to "remember" a user or a prior
  decision. A gateway that accumulated that would have stopped being a gateway.
- **Synapse does not ship an inbox UI.** `GET /internal/tasks?state=input-required` is the query an
  agent-inbox interface would render — filterable, paginated, carrying each row's approval or
  question artifact inline so a client needs no extra fetch per row — but it is the query, not the
  interface. Building that interface is left to whoever operates one.

## Not yet built: the trigger plane {#not-yet-built-the-trigger-plane}

Everything above answers "what happens once a task exists." Nothing in this tree yet answers "what
creates one from outside an A2A call" — a webhook receiver, a queue consumer, a schedule, or a
general event-to-agent binding. `TaskBroker::create` is already a plain Rust API, reachable with
`default-features = false` and independent of the HTTP surface, specifically so a future trigger
plane (or an embedder such as `wine2o2` or `talos`) has a stable entry point to call. But this
project ships no HTTP route, consumer, or scheduler that calls it from an external event today —
`message/send` and its streaming equivalents are its only callers in this codebase, and a general
trigger-to-task binding is target architecture, not shipped behaviour, until that plane is
actually built.

## Configuration {#configuration}

Every `SYNAPSE_TASKS_*` variable is listed under
[A2A durable tasks](../configuration/environment-variables.md#a2a-durable-tasks) in the environment
variables reference, with two things worth flagging here rather than only in a table: the
dispatcher's and reaper's own sweep intervals (5s) and outbound HTTP timeouts (30s and 120s,
respectively) are hardcoded in `main.rs`, not environment variables, unlike every neighboring knob
— so there is nothing to tune there today — and `SYNAPSE_TASKS_HEARTBEAT_SECS`'s `ttl/3` clamp
(above) means it is not a free dial either.
