//! Recolectores de hardware, red y autoobservación (variables 1 a 5, 8 y 12 a 14).

mod cpu;
mod disk;
mod load;
mod memory;
mod net;
mod self_monitor;

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use anyhow::{Context, Result};
use telemetry_proto::v1::MetricSample;

pub use cpu::CpuCollector;
pub use disk::DiskCollector;
pub use load::LoadCollector;
pub use memory::MemoryCollector;
pub use net::NetCollector;
pub use self_monitor::SelfMonitor;

use crate::config::AgentConfig;

/// Fuente de un grupo de variables: añadir una no requiere cambiar el planificador.
pub trait Collector: Send {
    fn name(&self) -> &'static str;
    fn period(&self) -> Duration;
    /// Lee la fuente y completa su grupo en la muestra; si falla, el grupo queda ausente.
    fn collect(&mut self, sample: &mut MetricSample) -> Result<()>;
}

/// Los recolectores de la Figura 4.5. Las variables por diferencia toman aquí su primera lectura.
pub fn all(config: &AgentConfig, tx_bytes: Arc<AtomicU64>) -> Result<Vec<Box<dyn Collector>>> {
    Ok(vec![
        Box::new(CpuCollector::new()?),
        Box::new(MemoryCollector::default()),
        Box::new(NetCollector::new(&config.iface)?),
        Box::new(SelfMonitor::new(tx_bytes)?),
        Box::new(LoadCollector),
        Box::new(DiskCollector::new(config.mounts.clone())),
    ])
}

fn read(path: &str) -> Result<String> {
    std::fs::read_to_string(path).with_context(|| format!("cannot read {path}"))
}

/// `part` respecto a `total` en porcentaje, entre 0 y 100.
fn percent(part: f64, total: f64) -> f32 {
    if total > 0.0 {
        (100.0 * part / total).clamp(0.0, 100.0) as f32
    } else {
        0.0
    }
}
