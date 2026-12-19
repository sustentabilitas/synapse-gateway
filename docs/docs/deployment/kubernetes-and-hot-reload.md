---
sidebar_position: 3
title: Kubernetes and hot-reload
description: Zero-downtime atomic configuration hot-reload, declarative Kubernetes CRDs (synapse.sustentabilitas.io/v1alpha1), and graceful SIGTERM connection and ledger draining.
---

`synapse-gateway` supports zero-downtime atomic configuration hot-reload, a built-in Kubernetes
CustomResourceDefinition (CRD) Watch controller (`synapse.sustentabilitas.io/v1alpha1`), and
graceful `SIGTERM` / `SIGINT` connection and cost-ledger draining without external sidecars or
operator binaries.

## Zero-downtime atomic hot-reload {#zero-downtime-atomic-hot-reload}

Every request entering the gateway clones a single `Arc<GatewaySnapshot>` from a
`parking_lot::RwLock<Arc<GatewaySnapshot>>` (never holding any lock across `.await`) for the
duration of that request. When a reload runs, `ReloadCoordinator` parses, merges, and
cross-validates a complete candidate snapshot off the hot path before committing:

- **Reloaded atomically (`GatewaySnapshot`)**: chat and embedding routes (`routes.toml`), token
  pricing (`pricing.toml`), guardrail policies and compiled span scanners (`guardrails.toml`), 2D
  UHP harness routes (`harnesses.toml`), AI task types (`ai_task_types.toml`), declarative RBAC
  (`access_policy.toml`), external service extensions (`extensions.toml`), rate limits and rolling
  USD spend quotas (`quotas.toml`), declarative MCP tool servers (`mcp.toml`), and declarative A2A
  peer agents (`a2a.toml`).
- **Preserved across reloads**:
  - **In-flight requests and streams**: active SSE chat completions, Gemini/Jev passthrough streams,
    MCP tool calls, A2A streams, and pinned UHP harness sessions finish on the snapshot revision
    they started with.
  - **Live quota buckets and rolling spend (`QuotaTracker`)**: token-bucket balances, active
    `in_flight` concurrency leases, and 60-slot rolling USD ring buffers live in a process-lifetime
    tracker on `Gateway` outside `GatewaySnapshot`, so raising or lowering limits via hot-reload
    takes effect immediately without resetting consumed usage.
  - **Circuit breakers and provider clients**: `Catalog::rebuild_preserving` reuses existing
    provider instances and per-provider circuit-breaker state (open/half-open windows are
    never reset by a config reload).
  - **Runtime admin registrations**: A2A agents and MCP servers carry `RegistrationSource::Runtime`
    when registered via `/internal/a2a/agents` or `/internal/mcp/servers`, and
    `RegistrationSource::Declarative` when loaded from TOML or Kubernetes CRDs.
    `reconcile_declarative` adds, updates, and prunes declarative entries under a single write lock
    without evicting runtime registrations.
- **All-or-nothing rollback**: if any file or CRD fails parsing, `${ENV_VAR}` header expansion,
  provider validation, A2A seed card fetching, or `SYNAPSE_GUARDRAILS=required` cross-checks, the
  candidate is discarded, the active revision keeps serving traffic unchanged, and
  `synapse_config_reloads_total{outcome="error"}` increments.

:::note Startup-only settings
Listener bind addresses (`SYNAPSE_ADDR`, `SYNAPSE_ADMIN_ADDR`, `SYNAPSE_METRICS_ADDR`), ledger sink
connections (`SYNAPSE_LEDGER_*`), and inbound auth/STS settings (`SYNAPSE_AUTH_MODE`,
`SYNAPSE_OIDC_*`, `SYNAPSE_STS_*`) are bound once at process boot and require a restart to change
(SPIFFE X.509 SVIDs and CA bundles under `SYNAPSE_SPIFFE_DIR` already rotate automatically every 30
seconds).
:::

### Reload triggers {#reload-triggers}

All four triggers serialize through the same coordinator mutex and update
[`synapse_config_revision`](../reference/metrics-catalogue.md#configuration-hot-reload):

1. **Admin HTTP API (`trigger="http"`)**: `POST /internal/reload` on `SYNAPSE_ADMIN_ADDR` (default
   `127.0.0.1:8081`) validates and swaps the candidate snapshot synchronously, returning `200 OK`
   with a `ReloadSummary` JSON payload or `422 Unprocessable Entity` with the validation error and
   active `revision` on rollback. `GET /internal/reload/status` returns the active `ReloadSummary`
   (including `last_error` if the most recent reload failed). See
   [Configuration hot-reload](../reference/http-api.md#configuration-hot-reload).
2. **`SIGHUP` (`trigger="sighup"`)**: on Unix, `kill -HUP <pid>` triggers an asynchronous reload.
3. **ConfigMap and file digest watcher (`trigger="watch"`)**: set `SYNAPSE_CONFIG_WATCH=true`
   (polling interval `SYNAPSE_CONFIG_WATCH_INTERVAL_SECS`, default `5`, minimum `1`). On each tick,
   the gateway computes a deterministic content fingerprint across all ten configuration paths
   following symlinks, so Kubernetes ConfigMap atomic `..data` symlink swaps trigger a single
   coalesced reload as soon as kubelet updates the volume.
4. **Kubernetes CRD Watch (`trigger="k8s"`)**: set `SYNAPSE_K8S_WATCH=true` to watch
   `synapse.sustentabilitas.io/v1alpha1` custom resources directly from the Kubernetes API server
   with a `200ms` cross-resource debounce window.

```bash
# Trigger an immediate reload and inspect the active revision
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

## Kubernetes CRD controller {#kubernetes-crd-controller}

When `SYNAPSE_K8S_WATCH=true`, `synapse-gateway` runs an in-process REST + chunked NDJSON watch
controller (`reqwest` + `rustls`, `4 MiB` per-line cap, automatic `410 Gone` relist recovery, and
bounded exponential backoff) for six namespaced CRDs in group
`synapse.sustentabilitas.io/v1alpha1`.

### Install CRDs and RBAC {#install-crds-and-rbac}

Apply the CRD schemas and least-privilege `get`/`list`/`watch` RBAC manifests shipped in
`deploy/kubernetes/`:

```bash
kubectl apply -f deploy/kubernetes/crds/synapse-crds.yaml
kubectl apply -f deploy/kubernetes/rbac.yaml
```

`deploy/kubernetes/rbac.yaml` contains two sections:

- **Single-namespace watch (Section 1)**: `ServiceAccount`, `Role`, and `RoleBinding` granting
  `get`, `list`, and `watch` on the six Synapse CRD resources in one namespace (the default when
  `SYNAPSE_K8S_NAMESPACE` is unset or set to a specific namespace).
- **Cluster-wide watch (Section 2)**: `ClusterRole` and `ClusterRoleBinding` required only when
  `SYNAPSE_K8S_NAMESPACE=*`. Omit Section 2 for namespace-scoped deployments.

### Controller environment variables {#controller-environment-variables}

| Variable | Default | Description |
|---|---|---|
| `SYNAPSE_K8S_WATCH` | `false` | Set to `true` (or `1`) to perform an initial blocking CRD list sync before binding listeners and start background watch loops for all six CRDs. When enabled, base `routes.toml` and `pricing.toml` files become optional so the gateway can run purely from CRDs. |
| `SYNAPSE_K8S_NAMESPACE` | ServiceAccount namespace or `"default"` | Namespace to watch. When unset, reads `/var/run/secrets/kubernetes.io/serviceaccount/namespace` (falling back to `"default"`). Set to `*` for cluster-wide watches across all namespaces. |
| `SYNAPSE_K8S_TOKEN_PATH` | `/var/run/secrets/kubernetes.io/serviceaccount/token` | Bearer token file re-read from disk before every list/watch request so kubelet projected ServiceAccount token rotation works without restarting pods. |
| `SYNAPSE_K8S_CA_PATH` | `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt` | PEM CA bundle verifying the Kubernetes API server TLS certificate (optional when `SYNAPSE_K8S_API_URL` uses `http://` in local test environments). |
| `SYNAPSE_K8S_API_URL` | `https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT` | Optional explicit `http://` or `https://` API server URL override (no userinfo, query, or fragment). |

### Precedence and conflict rules {#precedence-and-conflict-rules}

On startup and on every reload, `K8sResourceStore` builds a `ConfigOverlay` merged on top of any
mounted TOML files:

1. **Keyed overlay (`CRD > TOML`)**:
   - `SynapseRoute` (`spec.alias`, defaulting to `metadata.name`) overrides a matching chat route
     `[routes."<alias>"]` or embedding route `[embeddings."<alias>"]` in `routes.toml`. Setting
     `spec.aiTaskType` on a chat route also overrides that alias's mapping in `ai_task_types.toml`.
   - `SynapseGuardrailPolicy` (`spec.policy`, defaulting to `metadata.name`) overrides
     `[guardrails.<policy>]` in `guardrails.toml`.
   - `SynapseMcpServer` (`spec.name`, defaulting to `metadata.name`) overrides a matching `name` in
     `mcp.toml` (supporting `${ENV_VAR}` expansion in `spec.headers` with secret-redacted errors).
   - `SynapseA2aAgent` (`spec.id`, defaulting to `metadata.name`) overrides a matching `id` in
     `a2a.toml`.
2. **Deterministic RBAC and quota composition (`SynapseAccessPolicy`, `SynapseQuotaPolicy`)**:
   - Rules from `access_policy.toml` load first, followed by `spec.rules` from every cached
     `SynapseAccessPolicy` sorted deterministically by `(metadata.namespace, metadata.name)`. Because
     RBAC evaluates `Deny > Allow > Default-Deny`, explicit `effect: deny` rules always win.
   - Presence of **any** `SynapseAccessPolicy` resource (even with `spec: { rules: [] }`) activates
     enforcing default-deny RBAC unless `SYNAPSE_ACCESS_POLICY_MODE=disabled`.
   - Rules from `quotas.toml` load first, followed by `spec.rules` from every cached
     `SynapseQuotaPolicy` sorted deterministically by `(metadata.namespace, metadata.name)`. Presence
     of **any** `SynapseQuotaPolicy` resource activates enforcing quota evaluation unless
     `SYNAPSE_QUOTAS_MODE=disabled`.
3. **Fail-closed collision and schema checks**:
   - Every CRD `spec` rejects unknown fields (`deny_unknown_fields`).
   - If two CRDs claim the same route `alias`, guardrail `policy`, MCP server `name`, or A2A agent
     `id` (for example across two namespaces under `SYNAPSE_K8S_NAMESPACE=*`), if two quota rules
     share the same `name` across `quotas.toml` and `SynapseQuotaPolicy` CRDs, or if a CRD
     references a missing guardrail policy under `SYNAPSE_GUARDRAILS=required`, the candidate reload
     fails closed and the active snapshot continues serving until the offending CRD is fixed or
     deleted.

### Custom resource examples {#custom-resource-examples}

#### `SynapseRoute` (`sroute`) {#synapseroute}

Declares a static or `strategy: jev` chat route, or (mutually exclusively) an `embedding` alias:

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

Declares input/output span scanners, optional Jev `classifier`, and optional `modelArmor` screening:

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

Declares default-deny RBAC rules across MCP servers/tools and A2A peer agents:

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

Registers a governed Streamable HTTP MCP server with `${ENV_VAR}` outbound header expansion:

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

Registers an A2A peer agent either with an inline `card` object or by fetching `cardUrl` (defaulting
to `{endpointUrl}/.well-known/agent.json` when both `card` and `cardUrl` are omitted):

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

Declares rate limits, active concurrency caps, and rolling USD spend quotas across Model, MCP, and
A2A surfaces (see [Quotas and rate limiting](../configuration/quotas-and-rate-limiting.md)):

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

## Graceful shutdown and Kubernetes pod lifecycle {#graceful-shutdown}

On `SIGTERM` or `SIGINT`, `synapse-gateway` executes a bounded, ordered shutdown within
`SYNAPSE_SHUTDOWN_TIMEOUT_SECS` (default `30`, valid range `1..=3600`):

1. **Stop accepting new connections and background watches**: the API listener (both plain HTTP and
   SPIFFE mTLS / TLS via `serve_tls_with_drain`), admin listener, metrics listener, file watcher,
   and Kubernetes CRD watch loops stop accepting new work immediately.
2. **Drain in-flight requests**: open HTTP/1.1 and HTTP/2 streams — including streamed SSE responses
   and active tool/agent calls — run to completion up to `SYNAPSE_SHUTDOWN_TIMEOUT_SECS`. Connections
   still hung when the budget expires are aborted cleanly.
3. **Flush the cost ledger (`LedgerHandle::shutdown`)**: after HTTP handlers finish enqueueing usage
   events, the background ledger worker drains every queued `UsageEntry` in FIFO order to SQLite,
   Postgres, Pub/Sub, or SNS (guaranteed at least `1s` of flush budget even if connection draining
   consumed `SYNAPSE_SHUTDOWN_TIMEOUT_SECS`).

In Kubernetes, set `terminationGracePeriodSeconds` higher than `SYNAPSE_SHUTDOWN_TIMEOUT_SECS` (plus
any `preStop` delay used to let Ingress / kube-proxy endpoint removal propagate before closing the
listener) so kubelet never sends `SIGKILL` mid-flush:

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
