//! API de consulta REST y WebSocket del servidor central (Figura 4.6, issue #27).

use std::env;
use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;

use server::flux::{FluxConfig, FluxQueryClient};
use server::query_api::{MetricsStore, build_router};
use tokio::net::TcpListener;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

/// Dirección de escucha por defecto para `api-consulta` (puerto 8080).
const DEFAULT_LISTEN_ADDR: &str = "0.0.0.0:8080";

/// Inicializa el registro estructurado respetando `RUST_LOG`.
fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
}

/// Resuelve la dirección de escucha desde `API_LISTEN_ADDR` o usa el valor por defecto.
fn resolve_listen_addr() -> Result<SocketAddr, Box<dyn Error>> {
    let raw = env::var("API_LISTEN_ADDR").unwrap_or_else(|_| DEFAULT_LISTEN_ADDR.to_owned());
    Ok(raw.parse()?)
}

/// Espera `SIGINT` o `SIGTERM` (`docker stop`) para cerrar el servidor HTTP de forma ordenada.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = match signal(SignalKind::terminate()) {
            Ok(sig) => sig,
            Err(err) => {
                tracing::error!(error = %err, "failed to install SIGTERM handler");
                let _ = tokio::signal::ctrl_c().await;
                info!("shutdown signal received, stopping api-consulta");
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }

    #[cfg(not(unix))]
    {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %err, "failed to install ctrl_c signal handler");
        }
    }

    info!("shutdown signal received, stopping api-consulta");
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    init_tracing();

    let addr = resolve_listen_addr()?;
    let store: Option<Arc<dyn MetricsStore>> = match FluxConfig::from_env() {
        Some(cfg) => Some(Arc::new(FluxQueryClient::new(cfg))),
        None => {
            warn!("INFLUXDB_URL or INFLUXDB_TOKEN not set; REST endpoints will return 503");
            None
        }
    };

    let app = build_router(store);
    let listener = TcpListener::bind(addr).await?;
    info!(
        version = env!("CARGO_PKG_VERSION"),
        %addr,
        "starting api-consulta server"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}
