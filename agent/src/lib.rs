//! Agente de telemetría del nodo cliente (Figura 4.5).

pub mod buffer;
pub mod client;
pub mod collectors;
pub mod config;
pub mod interceptor;
pub mod scheduler;

use std::future::{Future, pending};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use tokio::time::timeout;
use tracing::{info, warn};

use buffer::BatchBuffer;
use client::TelemetryClient;
use config::AgentConfig;
use interceptor::RequestInterceptor;
use scheduler::Scheduler;

/// Margen para entregar los lotes pendientes al detener el agente.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

pub struct Agent {
    config: AgentConfig,
}

impl Agent {
    pub fn new(config: AgentConfig) -> Self {
        Self { config }
    }

    /// Inicia las tareas del agente y las mantiene hasta que `shutdown` se completa.
    pub async fn run(self, shutdown: impl Future<Output = ()>) -> Result<()> {
        let buffer = Arc::new(BatchBuffer::new(
            self.config.node_id.clone(),
            now_ms(),
            self.config.batch_interval_s,
            self.config.buffer_capacity,
        ));
        let tx_bytes = Arc::new(AtomicU64::new(0));
        let mut collectors = collectors::all(&self.config, tx_bytes.clone())?;
        let mut interceptor = match self.config.service_ports.as_slice() {
            [] => None,
            ports => Some(RequestInterceptor::start(&self.config.iface, ports)?),
        };
        if let Some(interceptor) = &interceptor {
            collectors.push(Box::new(interceptor.collector()));
        }
        let client = TelemetryClient::new(&self.config, buffer.clone(), tx_bytes)?.run();
        let scheduler = Scheduler::new(collectors, buffer.clone()).run();
        tokio::pin!(client);

        let capture_failed = async {
            match &mut interceptor {
                Some(interceptor) => interceptor.failed().await,
                None => pending().await,
            }
        };

        // Sin captura los contadores quedarían en cero como si no hubiera tráfico: el agente se detiene.
        let result = tokio::select! {
            () = &mut client => Ok(()),
            () = scheduler => Ok(()),
            () = shutdown => Ok(()),
            error = capture_failed => Err(error),
        };

        info!("stopping, delivering pending batches");
        buffer.flush();
        let drained = tokio::select! {
            () = &mut client => false,
            result = timeout(DRAIN_TIMEOUT, buffer.wait_empty()) => result.is_ok(),
        };
        if !drained {
            warn!(
                pending = buffer.pending(),
                "stopped with undelivered batches"
            );
        }
        result
    }
}

/// Hora del nodo en milisegundos desde la época Unix.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as i64)
}
