//! Servicio de ingesta del servidor central (Figuras 4.6, 4.8 y 4.12).

use std::env;
use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use server::aggregator::{Aggregator, DEFAULT_LINK_CAPACITY_BPS};
use server::heartbeat::{DEFAULT_HEARTBEAT_TIMEOUT, HeartbeatMonitor};
use server::influx::{InfluxConfig, InfluxWriter};
use server::ingest::IngestService;
use server::live::{DEFAULT_LIVE_CHANNEL_CAPACITY, LiveBroadcaster};
use server::queue::{DEFAULT_INGEST_QUEUE_CAPACITY, IngestQueue};
use server::registry::NodeRegistry;
use tonic::transport::Server;
use tracing::{debug, info, warn};
use tracing_subscriber::EnvFilter;

/// Dirección de escucha por defecto para `TelemetryService` y `LiveFeedService` (puerto 50051).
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

/// Resuelve la capacidad de la cola acotada desde `INGEST_QUEUE_CAPACITY`.
fn resolve_queue_capacity() -> Result<usize, Box<dyn Error>> {
    match env::var("INGEST_QUEUE_CAPACITY") {
        Ok(raw) => {
            let value: usize = raw.parse()?;
            Ok(value.max(1))
        }
        Err(_) => Ok(DEFAULT_INGEST_QUEUE_CAPACITY),
    }
}

/// Resuelve la capacidad nominal del enlace en bps desde `LINK_CAPACITY_BPS` (1 Gbps por defecto).
fn resolve_link_capacity_bps() -> Result<u64, Box<dyn Error>> {
    match env::var("LINK_CAPACITY_BPS") {
        Ok(raw) => {
            let value: u64 = raw.parse()?;
            Ok(value.max(1))
        }
        Err(_) => Ok(DEFAULT_LINK_CAPACITY_BPS),
    }
}

/// Resuelve el plazo de inactividad de latidos desde `HEARTBEAT_TIMEOUT_S` (15 s por defecto).
fn resolve_heartbeat_timeout() -> Result<Duration, Box<dyn Error>> {
    match env::var("HEARTBEAT_TIMEOUT_S") {
        Ok(raw) => {
            let secs: u64 = raw.parse()?;
            Ok(Duration::from_secs(secs.max(1)))
        }
        Err(_) => Ok(DEFAULT_HEARTBEAT_TIMEOUT),
    }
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
    let queue_capacity = resolve_queue_capacity()?;
    let link_capacity_bps = resolve_link_capacity_bps()?;
    let heartbeat_timeout = resolve_heartbeat_timeout()?;

    let (queue, receiver) = IngestQueue::new(queue_capacity);
    let registry = Arc::new(NodeRegistry::new());
    let live = LiveBroadcaster::new(DEFAULT_LIVE_CHANNEL_CAPACITY);

    let (influx_writer, influx_handle) = match InfluxConfig::from_env() {
        Some(cfg) => {
            let (writer, handle) = InfluxWriter::spawn(cfg);
            (Some(writer), Some(handle))
        }
        None => {
            warn!("INFLUXDB_URL or INFLUXDB_TOKEN not set; running without InfluxDB persistence");
            (None, None)
        }
    };

    let live_for_heartbeat = live.clone();
    let (monitor, monitor_handle) = HeartbeatMonitor::spawn(
        Arc::clone(&registry),
        heartbeat_timeout,
        influx_writer.clone(),
        move |update| {
            let subscribers = live_for_heartbeat.publish(update);
            debug!(subscribers, "published node status live update");
        },
    );

    let live_for_aggregator = live.clone();
    let aggregator = Aggregator::new(link_capacity_bps);
    let consumer = tokio::spawn(async move {
        let mut agg = aggregator;
        let mut rx = receiver;
        while let Some(envelope) = rx.recv().await {
            if let Some(batch) = agg.process_batch(&envelope.batch) {
                debug!(
                    points = batch.points.len(),
                    live_updates = batch.live_updates.len(),
                    "batch aggregated"
                );
                if let Some(writer) = &influx_writer
                    && let Err(err) = writer.write(batch.points).await
                {
                    warn!(error = %err, "failed to enqueue points to influx writer");
                }
                for update in batch.live_updates {
                    live_for_aggregator.publish(update);
                }
            }
        }
    });

    info!(
        version = env!("CARGO_PKG_VERSION"),
        %addr,
        queue_capacity = queue.capacity(),
        link_capacity_bps,
        heartbeat_timeout_s = heartbeat_timeout.as_secs(),
        "starting ingesta-grpc server"
    );

    let service = IngestService::new(queue, registry, Some(monitor), live);
    Server::builder()
        .add_service(service.clone().into_server())
        .add_service(service.into_live_feed_server())
        .serve_with_shutdown(addr, shutdown_signal())
        .await?;

    let _ = consumer.await;
    let _ = monitor_handle.await;
    if let Some(handle) = influx_handle {
        let _ = handle.await;
    }
    Ok(())
}
