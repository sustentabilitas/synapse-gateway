# Changelog

## Unreleased

### Added

- **OpenTelemetry 0.32 distributed tracing, W3C Trace Context propagation, structured JSON logs, and opt-in metadata-only HTTP access logs (`src/tracing_otel.rs`, `src/proxy.rs`, `src/dpop_client.rs`, `src/config.rs`)**:
  - **End-to-end W3C `traceparent` + `tracestate` propagation & `x-trace-id`**: strictly parses inbound W3C `traceparent` and sanitizes `tracestate` (`<= 512` printable ASCII bytes; strips malformed headers and mints a fresh root trace when absent), opens an `HTTP {method} {route}` `SpanKind::Server` span (`HTTP {method}` on unmatched `404` routes), injects a distinct child `SpanKind::Client` `traceparent` + `tracestate` on every upstream attempt (including retries and `oauth.token_exchange` on `POST /oauth/token`), keeps streaming `Client` + `Server` spans open until EOF or disconnect via `TracedProxyBody`, and stamps `x-trace-id` on responses.
  - **OTLP/HTTP trace export & graceful shutdown flush (`ProxyTracer`, `ProxyTracerHandle`)**: configures `SdkTracerProvider` via `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` or `<OTEL_EXPORTER_OTLP_ENDPOINT>/v1/traces`, `OTEL_SERVICE_NAME` (default `synapse-proxy`), and `OTEL_TRACES_SAMPLER` + `OTEL_TRACES_SAMPLER_ARG` (plus `otlp_endpoint`, `otlp_traces_endpoint`, and `otel_service_name` in `synapse-proxy.toml`), flushing buffered spans via `tracer_handle.shutdown_async()` during `SIGTERM` / `SIGINT` drain; also adds `/healthz` and `/readyz` probe aliases alongside `/healthz/{liveness,readiness}`.
  - **Structured JSON logging & metadata-only HTTP access logs**: adds `SYNAPSE_PROXY_LOG_FORMAT=text|json` (falling back to `SYNAPSE_LOG_FORMAT` and `log_format` in `synapse-proxy.toml`, correlated with `span: { name: "proxy_request", trace_id, span_id }`) and opt-in `SYNAPSE_PROXY_ACCESS_LOG=true` (falling back to `SYNAPSE_ACCESS_LOG` and `access_log` in `synapse-proxy.toml`, emitting metadata-only `synapse_proxy::access` events with `method`, `path`, `route`, `status`, `duration_ms`, and `trace_id`, skipping `/healthz`, `/healthz/{liveness,readiness}`, `/readyz`, and `/metrics`, and never logging bodies, query strings, or headers).
- **Outbound SPIFFE X.509-SVID mTLS and automatic RFC 8693 / RFC 9449 DPoP signing**:
  - `[identity.spiffe]`: live-reloading outbound `rustls` client mTLS (`dir` auto-detecting GKE Managed Workload Identity `certificates.pem`/`private_key.pem`/`ca_certificates.pem` or SPIRE `svid.pem`/`key.pem`/`bundle.pem`, or explicit `cert_path`/`key_path`/`bundle_path`, `server_trust_domains`, and `refresh_secs` defaulting to `30`) with background rotation via `SpiffeWatcherGuard`.
  - `[identity.dpop]` and per-route `auth = "dpop"`: generates an ephemeral `ES256` (P-256) keypair in RAM at startup (`DpopTokenManager`), automatically exchanges and caches sender-constrained access tokens against `token_url` (`grant_type = urn:ietf:params:oauth:grant-type:token-exchange`) with per-key `(tenant, user, sha256(subject_token))` cache-miss coalescing, strips untrusted inbound `Authorization`/`DPoP` headers, signs a fresh single-use RFC 9449 `DPoP` proof (`htm`, `htu`, `iat`, `jti`, `ath`) on every outbound attempt (including retries), and performs compare-and-evict token invalidation on upstream `401 Unauthorized` responses.
  - Disables outbound HTTP redirect following (`reqwest::redirect::Policy::none()`) so sender-constrained `Authorization` and `DPoP` headers are never forwarded across cross-URI redirects.
  - Adds the `synapse_proxy_token_exchanges_total{outcome}` counter (`ok` | `error`).

## 1.0.2

## 1.0.1

- Relicensed from AGPL-3.0-only to MPL-2.0 (Mozilla Public License 2.0).

## 1.0.0

## 0.2.22

- Fix OTLP metric export: `PeriodicReader` exports on its own thread with no tokio runtime, so the async reqwest client panicked ("no reactor running") on every export. `opentelemetry-otlp` now uses the blocking reqwest client (`default-features = false`, features `http-proto`, `metrics`, `reqwest-blocking-client`).

## 0.2.21


## 0.2.19


## 0.2.18

## Unreleased

## 1.0.2

## 1.0.1

- Retry transient upstream send failures before answering 502 `request_failed`: connect errors (which never reached the upstream, e.g. MCS/clusterset endpoint churn) are retried for any method, other send errors only for idempotent methods. Default 2 retries with 200ms exponential backoff; tune via `SYNAPSE_PROXY_UPSTREAM_SEND_RETRIES` (0 disables) and `SYNAPSE_PROXY_UPSTREAM_RETRY_BACKOFF_MS`. Retries are counted in the new `synapse_proxy_upstream_retries_total` metric, and both retries and final send failures now log a `tracing` warning (previously a failed send was invisible in logs).

## 0.2.17


## 0.2.16


## 0.2.14


## 0.2.13


## 0.2.11

- Remove the MCP gateway wiring: `synapse-proxy` is now a generic reverse-proxy that depends only on the extracted `synapse-context` leaf. The MCP gateway lives in the separate `synapse-mcp` crate and is mounted by downstream brokers, so `synapse-proxy` no longer pulls `rmcp`.

## 0.2.10


## 0.2.8


## 0.2.7

- Fix upstream forwarding after JSON body transforms (`inject` / `wrap` on `body`): strip stale client `Content-Length` and `Transfer-Encoding` so reqwest sends the full re-serialized body (fixes truncated JSON at upstream when callers like Python urllib set length for the pre-transform payload).

## 0.2.6

## 0.2.4


## 0.2.3


## 0.2.2


## 0.2.1

## 0.2.0

- Rule engine: context sources (`static` + `env` + admin push/clear), `require_context` gate, and a full transform pipeline (`inject`, `wrap`, `error_remap`) on request and response.
- Three concurrent listeners: data (`addr`), admin (`admin_addr`), metrics (`metrics_addr`) served via `tokio::try_join!` with graceful SIGTERM drain.
- OTel metrics exported in Prometheus format: `synapse_proxy_requests_total`, `synapse_proxy_request_duration_seconds`, `synapse_proxy_upstream_errors_total`, `synapse_proxy_transform_errors_total`.
- Custom transform extension API: `ProxyBuilder::request_transform` / `response_transform`.
- MCP/A2A-compatible: agent tool calls are plain `[[routes]]` using `inject` into `params.*` body paths plus streaming passthrough.
- Broker-parity integration test: wrap envelope + error_remap end-to-end.

## 0.1.0

- Initial release: config-driven passthrough routing (longest `path_prefix`
  match, optional prefix strip), static per-route header injection, streaming
  responses, `/healthz/{liveness,readiness}`, and graceful SIGTERM drain.
