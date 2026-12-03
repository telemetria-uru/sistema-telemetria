//! Servicio de ingesta del servidor central (Figura 4.6).

use std::env;
use std::error::Error;
use std::net::SocketAddr;

use server::ingest::IngestService;
use tonic::transport::Server;
use tracing::info;
use tracing_subscriber::EnvFilter;

/// Dirección de escucha por defecto para `TelemetryService` (puerto 50051).
const DEFAULT_LISTEN_ADDR: &str = "0.0.0.0:50051";

/// Inicializa el registro estructurado respetando `RUST_LOG`.
fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
}

/// Resuelve la dirección de escucha desde `INGEST_LISTEN_ADDR` o usa el valor por defecto.
fn resolve_listen_addr() -> Result<SocketAddr, Box<dyn Error>> {
    let raw = env::var("INGEST_LISTEN_ADDR").unwrap_or_else(|_| DEFAULT_LISTEN_ADDR.to_owned());
    Ok(raw.parse()?)
}

/// Espera `SIGINT` o `SIGTERM` (`docker stop`) para cerrar el servidor de forma ordenada.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = match signal(SignalKind::terminate()) {
            Ok(sig) => sig,
            Err(err) => {
                tracing::error!(error = %err, "failed to install SIGTERM handler");
                let _ = tokio::signal::ctrl_c().await;
                info!("shutdown signal received, stopping ingesta-grpc");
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

    info!("shutdown signal received, stopping ingesta-grpc");
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    init_tracing();

    let addr = resolve_listen_addr()?;
    info!(
        version = env!("CARGO_PKG_VERSION"),
        %addr,
        "starting ingesta-grpc server"
    );

    Server::builder()
        .add_service(IngestService::new().into_server())
        .serve_with_shutdown(addr, shutdown_signal())
        .await?;

    Ok(())
}
