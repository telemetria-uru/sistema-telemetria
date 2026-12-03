//! Interceptor pasivo de peticiones (Figura 4.11): variables 6, 7 y 10 sin modificar el servicio.

mod aggregator;
#[cfg_attr(not(target_os = "linux"), path = "capture_unsupported.rs")]
mod capture;
mod connection;
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod filter;
mod hpack;
mod http1;
mod http2;
mod stream;
mod tcp;

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Error, Result, anyhow};
use telemetry_proto::v1::MetricSample;
use tokio::sync::oneshot;
use tracing::{info, warn};

use crate::collectors::Collector;
use aggregator::RequestAggregator;
use capture::PacketCapture;
use connection::ConnectionDecoder;
use stream::{Exchange, Nanos};
use tcp::{Segment, TcpReassembler, TcpStats};

const MAINTENANCE: Duration = Duration::from_secs(10);

/// Captura en un hilo propio, para que una ráfaga de paquetes no retrase el muestreo ni el envío.
pub struct RequestInterceptor {
    aggregator: Arc<Mutex<RequestAggregator>>,
    stop: Arc<AtomicBool>,
    failure: oneshot::Receiver<Error>,
}

impl RequestInterceptor {
    pub fn start(iface: &str, service_ports: &[u16]) -> Result<Self> {
        let aggregator = Arc::new(Mutex::new(RequestAggregator::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let (failed, failure) = oneshot::channel();
        let worker = Worker {
            capture: PacketCapture::open(iface, service_ports)?,
            tcp: TcpReassembler::new(service_ports.to_vec()),
            iface: iface.to_owned(),
            ports: service_ports.to_vec(),
            aggregator: aggregator.clone(),
            stop: stop.clone(),
            reported: TcpStats::default(),
        };
        thread::Builder::new()
            .name("interceptor".into())
            .spawn(move || {
                if let Err(error) = worker.run() {
                    let _ = failed.send(error);
                }
            })
            .context("cannot start the interceptor thread")?;
        info!(iface, ports = ?service_ports, "request interceptor started");
        Ok(Self {
            aggregator,
            stop,
            failure,
        })
    }

    /// Entrega al planificador lo acumulado en cada segundo.
    pub fn collector(&self) -> RequestCollector {
        RequestCollector(self.aggregator.clone())
    }

    /// Espera a que la captura falle; no termina mientras funcione.
    pub async fn failed(&mut self) -> Error {
        (&mut self.failure)
            .await
            .unwrap_or_else(|_| anyhow!("the interceptor thread stopped unexpectedly"))
    }
}

impl Drop for RequestInterceptor {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

pub struct RequestCollector(Arc<Mutex<RequestAggregator>>);

impl Collector for RequestCollector {
    fn name(&self) -> &'static str {
        "requests"
    }

    fn period(&self) -> Duration {
        Duration::from_secs(1)
    }

    fn collect(&mut self, sample: &mut MetricSample) -> Result<()> {
        sample.requests = lock(&self.0).take();
        Ok(())
    }
}

struct Worker {
    capture: PacketCapture,
    tcp: TcpReassembler<ConnectionDecoder>,
    iface: String,
    ports: Vec<u16>,
    aggregator: Arc<Mutex<RequestAggregator>>,
    stop: Arc<AtomicBool>,
    reported: TcpStats,
}

impl Worker {
    fn run(mut self) -> Result<()> {
        let mut exchanges: Vec<Exchange> = Vec::new();
        let mut maintained = Instant::now();
        while !self.stop.load(Ordering::Relaxed) {
            match self.capture.next_packet() {
                Ok(Some(packet)) => {
                    if let Some(segment) = Segment::parse(packet.bytes, packet.at, packet.outgoing)
                    {
                        self.tcp.push(&segment, &mut exchanges);
                    }
                }
                Ok(None) => {}
                // El núcleo avisa una vez y reanuda la captura cuando la interfaz vuelve a estar activa.
                Err(error) if error.kind() == io::ErrorKind::NetworkDown => {
                    warn!(iface = self.iface, "capture interface is down");
                }
                Err(error) => return Err(error).context("packet capture failed"),
            }
            if !exchanges.is_empty() {
                let mut aggregator = lock(&self.aggregator);
                for exchange in exchanges.drain(..) {
                    aggregator.record(exchange.protocol, exchange.latency_ms(), exchange.ok);
                }
            }
            if maintained.elapsed() >= MAINTENANCE {
                maintained = Instant::now();
                self.maintain();
            }
        }
        self.maintain();
        Ok(())
    }

    fn maintain(&mut self) {
        self.tcp.evict_idle(now_ns());
        let dropped = self.capture.dropped();
        let TcpStats {
            gaps,
            lost,
            untracked,
        } = self.tcp.stats;
        if dropped > 0 || gaps > self.reported.gaps || lost > self.reported.lost {
            warn!(
                dropped_packets = dropped,
                gaps = gaps - self.reported.gaps,
                lost_connections = lost - self.reported.lost,
                "capture lost packets, some requests may not be counted"
            );
        }
        if untracked > 0 && self.reported.untracked == 0 {
            info!("ignoring connections opened before the agent started");
        }
        self.reported = self.tcp.stats;
        if self.capture.is_stale()
            && let Ok(capture) = PacketCapture::open(&self.iface, &self.ports)
        {
            info!(iface = self.iface, "capture interface was recreated");
            self.capture = capture;
        }
    }
}

/// Un pánico en el otro hilo no deja los contadores a medias: se pueden seguir usando.
fn lock(aggregator: &Mutex<RequestAggregator>) -> std::sync::MutexGuard<'_, RequestAggregator> {
    aggregator.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Hora del nodo, en el mismo reloj que las marcas del núcleo.
fn now_ns() -> Nanos {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos() as Nanos)
}
