use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};

use synapse::auth::{build_tls_server_config, serve_tls_with_drain, GatewayAuth};
use synapse::config::{AdminAddr, Config};
use synapse::k8s::K8sController;
use synapse::ledger::LedgerHandle;
use synapse::reload::{spawn_file_watcher, OverlaySource, ReloadCoordinator};
use synapse::server::apps_with_reload;

async fn wait_for_shutdown(mut rx: tokio::sync::watch::Receiver<bool>) {
    if *rx.borrow_and_update() {
        return;
    }
    loop {
        if rx.changed().await.is_err() || *rx.borrow_and_update() {
            return;
        }
    }
}

fn spawn_shutdown_signal_watcher(
    shutdown_tx: tokio::sync::watch::Sender<bool>,
) -> Result<tokio::task::JoinHandle<()>> {
    #[cfg(unix)]
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("installing SIGTERM signal handler")?;

    Ok(tokio::spawn(async move {
        #[cfg(unix)]
        let signal_name = tokio::select! {
            res = tokio::signal::ctrl_c() => {
                if let Err(e) = res {
                    tracing::warn!(error = %e, "failed listening for SIGINT");
                    return;
                }
                "SIGINT"
            }
            maybe_sig = sigterm.recv() => {
                if maybe_sig.is_none() {
                    return;
                }
                "SIGTERM"
            }
        };

        #[cfg(not(unix))]
        let signal_name = match tokio::signal::ctrl_c().await {
            Ok(()) => "SIGINT",
            Err(e) => {
                tracing::warn!(error = %e, "failed listening for SIGINT");
                return;
            }
        };

        tracing::info!(
            signal = signal_name,
            "received shutdown signal; draining connections"
        );
        let _ = shutdown_tx.send(true);
    }))
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let env: HashMap<String, String> = std::env::vars().collect();
    let config = Config::from_env_map(&env)?;
    synapse::telemetry::init_logging(config.log_format);

    // Prometheus is served on the metrics port; OTLP/HTTP is pushed as well
    // when OTEL_EXPORTER_OTLP_ENDPOINT is set.
    let metrics_sockaddr: std::net::SocketAddr = config
        .metrics_addr
        .parse()
        .with_context(|| format!("parsing SYNAPSE_METRICS_ADDR '{}'", config.metrics_addr))?;
    let non_empty = |key: &str| env.get(key).map(|s| s.trim()).filter(|s| !s.is_empty());
    let service_name = non_empty("OTEL_SERVICE_NAME").unwrap_or("synapse-gateway");
    let otlp_endpoint = non_empty("OTEL_EXPORTER_OTLP_ENDPOINT");
    let (metrics, exporter) = synapse::telemetry::install(otlp_endpoint, service_name)
        .context("installing metrics exporters")?;
    let tracer_handle = synapse::telemetry::install_tracer(
        config.otlp_traces_endpoint.as_deref(),
        service_name,
        config.otel_traces_sampler,
    )
    .context("installing OTel tracer")?;
    let metrics_listener = tokio::net::TcpListener::bind(metrics_sockaddr)
        .await
        .with_context(|| format!("binding SYNAPSE_METRICS_ADDR '{}'", config.metrics_addr))?;

    let auth = GatewayAuth::from_settings(&config.identity, metrics.clone())
        .context("initializing gateway identity and authentication")?;
    let tls = build_tls_server_config(&config.identity)
        .context("initializing gateway TLS / SPIFFE mTLS server config")?;

    let (store, spend_source) =
        synapse::ledger::connect::build_store_with_spend_source(&config, metrics.clone()).await;
    let ledger = LedgerHandle::spawn_with_metrics(store, 10_000, metrics.clone());

    // Unlike the ledger's resilient fan-out, a task-store connect failure or an
    // unsupported backend under Broker mode fails boot outright: see
    // `tasks::connect_store`. `TasksMode::Disabled` (the default) returns
    // `Ok(None)` before anything here reads `tasks_dsn` or touches a backend.
    let task_store = synapse::tasks::connect_store(&config)
        .await
        .context("initializing A2A durable task store")?;
    if let Some(ref store) = task_store {
        tracing::info!(
            tasks_mode = config.tasks_mode.as_str(),
            backend = store.backend_name(),
            "A2A task store connected"
        );
    }
    // Task 9: wire push-notification delivery into the one choke point every
    // transition path goes through (`TaskBroker::apply`), so any later
    // dispatch worker inherits this for free. Delivery needs the STS signer
    // to sign deliveries with — if STS isn't configured there is no key to
    // sign with, so push notifications simply never fire (logged once, not
    // a boot failure: an A2A task store with no STS signer is still a
    // perfectly valid deployment for everything else this binary does).
    let task_broker = task_store.map(|store| {
        let broker = synapse::tasks::machine::TaskBroker::new(
            store.clone(),
            config.tasks_mode,
            config.tasks_limits,
        )
        .with_push_allowlist(config.tasks_push_allowlist.clone());
        let broker = match auth.sts_signer() {
            Some(signer) => {
                let allowlist =
                    synapse::tasks::push::PushAllowlist::new(config.tasks_push_allowlist.clone());
                let handle = synapse::tasks::push::PushDispatcher::spawn(
                    store,
                    signer.clone(),
                    allowlist,
                    metrics.clone(),
                );
                broker.with_push_notifier(Arc::new(handle))
            }
            None => {
                tracing::warn!(
                    "SYNAPSE_TASKS_MODE is enabled but no STS signer is configured \
                     (neither SYNAPSE_STS_SIGNING_KEY_PATH nor SYNAPSE_STS_EPHEMERAL_KEY=true \
                     is set); push notification deliveries will never fire, since there is \
                     no key to sign them with"
                );
                broker
            }
        };
        Arc::new(broker)
    });
    // Task 16: the resumption worker needs its own clone of the broker —
    // the one below is moved into `ReloadCoordinator::bootstrap_with_tracer`
    // — plus the `Gateway`/`A2aRegistry` that coordinator builds, so it is
    // not actually spawned until after that call (see below).
    let task_broker_for_dispatch = task_broker.clone();
    // Task 18: the reaper needs the same deferred wiring, for the same
    // reason — its own clone, spawned only once `coordinator` exists.
    let task_broker_for_reaper = task_broker.clone();

    let k8s_controller = if config.k8s_watch {
        let controller =
            K8sController::from_config(&config).context("initializing Kubernetes CRD client")?;
        controller
            .sync_all()
            .await
            .context("initial Kubernetes CRD sync")?;
        Some(controller)
    } else {
        None
    };

    let overlay: Option<Arc<dyn OverlaySource>> = k8s_controller
        .as_ref()
        .map(|ctrl| ctrl.store() as Arc<dyn OverlaySource>);

    let coordinator = ReloadCoordinator::bootstrap_with_tracer(
        config.clone(),
        ledger.clone(),
        metrics.clone(),
        tracer_handle.tracer(),
        overlay,
        None,
        task_broker,
    )
    .await
    .context("bootstrapping gateway configuration")?;

    tracing::info!(
        guardrails = ?config.guardrails_mode,
        access_policy_mode = ?config.access_policy_mode,
        access_policy_enforcing = coordinator.gateway().access_policy().is_enforcing(),
        extensions_mode = ?config.extensions_mode,
        extensions_count = coordinator.gateway().extensions().len(),
        quotas_mode = ?config.quotas_mode,
        quotas_enforcing = coordinator.gateway().quota_policy().is_enforcing(),
        quota_rules_count = coordinator.gateway().snapshot().quota_rules_count(),
        tasks_mode = config.tasks_mode.as_str(),
        passthrough_models = ?config.passthrough_models,
        config_watch = config.config_watch,
        k8s_watch = config.k8s_watch,
        admin_addr = ?config.admin_addr,
        "guard settings"
    );

    let (app, admin_app) = apps_with_reload(
        Arc::clone(coordinator.gateway()),
        Arc::clone(coordinator.a2a_registry()),
        Arc::clone(coordinator.mcp_registry()),
        Some(Arc::clone(&coordinator)),
        config.admin_addr == AdminAddr::Shared,
        auth,
    );

    // Task 16: resumes approved tasks (claimed via the lease CAS, spec
    // §5.7) and expires pending approvals past `SYNAPSE_TASKS_APPROVAL_TTL_SECS`
    // (spec §5.5). Spawned only when a task broker exists at all — the same
    // zero-change guarantee `TasksMode::Disabled` gives every other
    // task-aware surface in this crate. Kept alive for the life of this
    // function (dropping it aborts the sweep loop); there is nothing to
    // gracefully drain, since the longest a single sweep iteration holds
    // anything is one bounded upstream HTTP call.
    let _dispatch_handle = task_broker_for_dispatch.map(|broker| {
        let clients = synapse::tasks::dispatch::DispatchClients {
            gateway: Arc::clone(coordinator.gateway()),
            registry: Arc::clone(coordinator.a2a_registry()),
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(30))
                .build()
                .unwrap_or_default(),
        };
        synapse::tasks::dispatch::DispatchWorker::spawn(broker, clients, Duration::from_secs(5))
    });

    // Task 18: recovers tasks whose owning replica died before releasing
    // its lease (spec §5.7) — the leased-and-expired subset only (fix
    // round 1, Important 4 — this comment previously overclaimed the
    // reaper as "the thing that actually terminates" every stale row
    // `_dispatch_handle`'s own widened `Working` sweep re-examines; that is
    // not true, since `expired_leases` can never see a row that was never
    // leased, or whose lease was already released cleanly — see
    // `tasks::reaper`'s own module docs for the full scope). Same
    // zero-change-when-disabled and lifetime shape as the dispatcher: only
    // spawned when a task broker exists, kept alive for the life of this
    // function, nothing to gracefully drain on shutdown.
    let _reaper_handle = task_broker_for_reaper.map(|broker| {
        let clients = synapse::tasks::reaper::ReaperClients {
            registry: Arc::clone(coordinator.a2a_registry()),
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                // A backstop, not the governing bound (Task 18 fix round 2,
                // Important 2 — this comment previously said the opposite).
                // `tasks::reaper::attempt_reattach`'s own `reattach_budget`
                // governs the ordinary case: it resets on every chunk the
                // upstream sends, so a still-working stream is never reaped
                // merely for running long, only for going idle a full
                // budget window (see `drain_and_apply`'s doc comment). This
                // 120s timeout is reqwest's own *absolute* per-request
                // ceiling — it covers the whole streamed body, not just the
                // connect phase — and exists only to bound the one
                // pathological case `reattach_budget` cannot: an upstream
                // that keeps dribbling bytes forever without ever reaching
                // a terminal frame. Combined with `REAP_CONCURRENCY`/
                // `REAP_PAGE_SIZE`, this value also sets the real worst
                // case for an entire sweep page under that same pathology
                // (~26 minutes at today's defaults, documented and accepted
                // rather than further bounded — see `tasks::reaper`'s own
                // module docs, Task 18 fix round 3, Important 2, for why).
                .timeout(Duration::from_secs(120))
                .build()
                .unwrap_or_default(),
            metrics: Arc::clone(coordinator.gateway().metrics()),
        };
        synapse::tasks::reaper::Reaper::spawn(broker, clients, Duration::from_secs(5))
    });

    let admin_listener_and_app = match (admin_app, &config.admin_addr) {
        (Some(admin_router), AdminAddr::Listen(addr)) => {
            let admin_listener = tokio::net::TcpListener::bind(addr)
                .await
                .with_context(|| format!("binding SYNAPSE_ADMIN_ADDR '{addr}'"))?;
            tracing::info!(addr = %addr, "synapse-gateway admin listening");
            Some((admin_listener, admin_router))
        }
        _ => None,
    };

    let listener = tokio::net::TcpListener::bind(&config.addr)
        .await
        .with_context(|| format!("binding SYNAPSE_ADDR '{}'", config.addr))?;

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let signal_handle = spawn_shutdown_signal_watcher(shutdown_tx.clone())?;

    let metrics_shutdown = shutdown_rx.clone();
    let metrics_handle = tokio::spawn(async move {
        if let Err(e) = axum::serve(
            metrics_listener,
            synapse::telemetry::metrics_router(exporter),
        )
        .with_graceful_shutdown(wait_for_shutdown(metrics_shutdown))
        .await
        {
            tracing::error!(error = %e, "metrics server stopped");
        }
    });
    tracing::info!(
        addr = %config.metrics_addr,
        otlp = otlp_endpoint.is_some(),
        "synapse-gateway metrics listening"
    );

    let admin_handle = admin_listener_and_app.map(|(admin_listener, admin_router)| {
        let admin_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            if let Err(e) = axum::serve(admin_listener, admin_router)
                .with_graceful_shutdown(wait_for_shutdown(admin_shutdown))
                .await
            {
                tracing::error!(error = %e, "admin server stopped");
            }
        })
    });

    let mut watcher_handles = Vec::new();
    if config.config_watch {
        watcher_handles.push(spawn_file_watcher(
            Arc::clone(&coordinator),
            config.config_watch_interval,
            shutdown_rx.clone(),
        ));
    }
    #[cfg(unix)]
    {
        watcher_handles.push(synapse::reload::spawn_sighup_listener(
            Arc::clone(&coordinator),
            shutdown_rx.clone(),
        )?);
    }
    if let Some(ref ctrl) = k8s_controller {
        watcher_handles.extend(ctrl.spawn_watchers(Arc::clone(&coordinator), shutdown_rx.clone()));
    }
    if !config.quota_sync_interval.is_zero() {
        if let Some(spend_source) = spend_source {
            watcher_handles.push(synapse::quotas::spawn_quota_sync(
                coordinator.gateway().quota_tracker().clone(),
                spend_source,
                config.quota_sync_interval,
                metrics.clone(),
                shutdown_rx.clone(),
            ));
        }
    }

    tracing::info!(
        addr = %config.addr,
        auth_mode = config.identity.mode.as_str(),
        tls = tls.is_some(),
        "synapse-gateway listening"
    );

    let main_shutdown = shutdown_rx.clone();
    let shutdown_timeout = config.shutdown_timeout;
    let mut main_handle = tokio::spawn(async move {
        match tls {
            Some(tls_material) => {
                serve_tls_with_drain(listener, tls_material, app, main_shutdown, shutdown_timeout)
                    .await
            }
            None => axum::serve(listener, app)
                .with_graceful_shutdown(wait_for_shutdown(main_shutdown))
                .await
                .map_err(anyhow::Error::from),
        }
    });

    let mut early_main_result: Option<Result<()>> = None;
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx.clone()) => {}
        join_res = &mut main_handle => {
            let _ = shutdown_tx.send(true);
            early_main_result = Some(
                join_res.context("main HTTP/TLS server task panicked")?,
            );
        }
    }

    let drain_started = tokio::time::Instant::now();
    let mut final_main_result = early_main_result;

    if final_main_result.is_none() {
        match tokio::time::timeout(shutdown_timeout, &mut main_handle).await {
            Ok(join_res) => {
                final_main_result = Some(join_res.context("main HTTP/TLS server task panicked")?);
            }
            Err(_) => {
                tracing::warn!(
                    timeout_secs = shutdown_timeout.as_secs(),
                    "main server drain timeout elapsed; aborting main server task"
                );
                main_handle.abort();
            }
        }
    }

    let remaining_aux = shutdown_timeout.saturating_sub(drain_started.elapsed());
    let mut aux_handles = watcher_handles;
    aux_handles.push(metrics_handle);
    if let Some(h) = admin_handle {
        aux_handles.push(h);
    }
    if tokio::time::timeout(remaining_aux, async {
        for h in &mut aux_handles {
            let _ = h.await;
        }
    })
    .await
    .is_err()
    {
        tracing::warn!("auxiliary server/watcher drain timeout elapsed; aborting remaining tasks");
        for h in &aux_handles {
            h.abort();
        }
    }

    signal_handle.abort();
    drop(coordinator);
    drop(k8s_controller);

    let ledger_budget = shutdown_timeout
        .saturating_sub(drain_started.elapsed())
        .max(Duration::from_secs(1));
    let flushed = ledger.shutdown(ledger_budget).await;
    let traces_flushed = tracer_handle.shutdown_async().await;
    tracing::info!(flushed, traces_flushed, "synapse-gateway shutdown complete");

    if let Some(res) = final_main_result {
        res?;
    }
    Ok(())
}
