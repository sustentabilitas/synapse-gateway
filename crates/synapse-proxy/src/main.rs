use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::Context as _;
use synapse_proxy::admin::admin_router;
use synapse_proxy::build_router;
use synapse_proxy::config::Config;
use synapse_proxy::http_client;
use synapse_proxy::metrics::{metrics_router, Metrics};
use synapse_proxy::proxy::AppState;
use synapse_proxy::tracing_otel::{init_logging, install_tracer};
use synapse_proxy::{ProxyBuilder, SpiffeWatcherGuard};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let config = Config::load()?;
    init_logging(config.log_format);

    let built = ProxyBuilder::from_config(config).build()?;
    let spiffe_watcher = SpiffeWatcherGuard::spawn(built.spiffe.as_ref());
    let (metrics, registry) =
        Metrics::with_otlp(built.otlp_endpoint.as_deref(), &built.otel_service_name)?;
    let tracer_handle = install_tracer(
        built.otlp_traces_endpoint.as_deref(),
        &built.otel_service_name,
        built.otel_traces_sampler,
    )
    .context("installing OTel tracer")?;
    let http_client = http_client::build_http_client_with_tls(built.client_tls)?;

    let shutting_down = Arc::new(AtomicBool::new(false));
    let state = AppState {
        routes: Arc::new(built.routes),
        context: built.context.clone(),
        client: http_client,
        shutting_down: shutting_down.clone(),
        metrics: Arc::new(metrics),
        dpop: built.dpop,
        spiffe_watcher,
        tracer: tracer_handle.tracer(),
        access_log: built.access_log,
    };

    let data = build_router(state);
    let admin = admin_router(built.context.clone());
    let metrics_app = metrics_router(registry);

    let data_l = tokio::net::TcpListener::bind(&built.addr).await?;
    let admin_l = tokio::net::TcpListener::bind(&built.admin_addr).await?;
    let metrics_l = tokio::net::TcpListener::bind(&built.metrics_addr).await?;
    tracing::info!(
        data = %built.addr,
        admin = %built.admin_addr,
        metrics = %built.metrics_addr,
        access_log = built.access_log,
        "synapse-proxy listening"
    );

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    // Signal task: flip readiness flag, drain briefly, then broadcast shutdown to all servers.
    let signal_task = spawn_signal_watcher(shutting_down.clone(), shutdown_tx)?;

    let data_srv =
        axum::serve(data_l, data).with_graceful_shutdown(shutdown_wait(shutdown_rx.clone()));
    let admin_srv =
        axum::serve(admin_l, admin).with_graceful_shutdown(shutdown_wait(shutdown_rx.clone()));
    let metrics_srv = axum::serve(metrics_l, metrics_app)
        .with_graceful_shutdown(shutdown_wait(shutdown_rx.clone()));

    let serve_res = tokio::try_join!(
        async { data_srv.await.map_err(anyhow::Error::from) },
        async { admin_srv.await.map_err(anyhow::Error::from) },
        async { metrics_srv.await.map_err(anyhow::Error::from) },
    );

    signal_task.abort();
    let _ = tracer_handle.shutdown_async().await;
    serve_res?;
    Ok(())
}

fn spawn_signal_watcher(
    shutting_down: Arc<AtomicBool>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    #[cfg(unix)]
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("installing SIGTERM handler")?;

    Ok(tokio::spawn(async move {
        #[cfg(unix)]
        tokio::select! {
            res = tokio::signal::ctrl_c() => {
                if let Err(e) = res {
                    tracing::warn!(error = %e, "failed listening for SIGINT");
                    return;
                }
            }
            maybe_sig = sigterm.recv() => {
                if maybe_sig.is_none() {
                    return;
                }
            }
        }

        #[cfg(not(unix))]
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::warn!(error = %e, "failed listening for SIGINT");
            return;
        }

        tracing::info!("synapse-proxy draining");
        shutting_down.store(true, Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let _ = shutdown_tx.send(true);
    }))
}

async fn shutdown_wait(mut rx: tokio::sync::watch::Receiver<bool>) {
    while !*rx.borrow_and_update() {
        if rx.changed().await.is_err() {
            break;
        }
    }
}
