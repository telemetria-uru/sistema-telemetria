//! Agregador de lotes de telemetría: deduplicación, percentiles, tasas y utilización
//! del enlace (Figuras 4.6 y 4.12, issue #23).

use std::collections::HashMap;

use telemetry_proto::v1::live_update::Update;
use telemetry_proto::v1::{
    LiveCpu, LiveDisk, LiveMemory, LiveMetrics, LiveNet, LiveOverhead, LiveRequests, LiveUpdate,
    MetricBatch, MetricSample, Protocol,
};
use tracing::{debug, info};

use crate::percentile::PercentileCalculator;
use crate::point::MetricPoint;
use crate::queue::IngestQueueReceiver;

/// Capacidad por defecto del enlace LAN del laboratorio: 1 Gbps.
pub const DEFAULT_LINK_CAPACITY_BPS: u64 = 1_000_000_000;

/// Intervalo de respaldo (1 s) cuando no hay muestra previa válida del nodo.
const DEFAULT_INTERVAL_S: f64 = 1.0;

/// Límite máximo de separación entre muestras consecutivas para calcular tasas (60 s).
const MAX_RATE_INTERVAL_MS: i64 = 60_000;

/// Resultado del procesamiento de un `MetricBatch` aceptado.
#[derive(Debug, Clone, Default)]
pub struct AggregatedBatch {
    pub points: Vec<MetricPoint>,
    pub live_updates: Vec<LiveUpdate>,
}

/// Agregador con estado por nodo para deduplicar lotes y calcular métricas derivadas.
#[derive(Debug)]
pub struct Aggregator {
    link_capacity_bps: u64,
    // Mapea node_id -> (agent_start_ms, último batch_seq procesado).
    last_seq: HashMap<String, (i64, u64)>,
    // Última marca de tiempo vista por nodo para calcular tasas con la diferencia real.
    last_timestamp_ms: HashMap<String, i64>,
}

impl Default for Aggregator {
    fn default() -> Self {
        Self::new(DEFAULT_LINK_CAPACITY_BPS)
    }
}

impl Aggregator {
    /// Crea un agregador configurado con la capacidad del enlace en bits por segundo.
    #[must_use]
    pub fn new(link_capacity_bps: u64) -> Self {
        Self {
            link_capacity_bps: link_capacity_bps.max(1),
            last_seq: HashMap::new(),
            last_timestamp_ms: HashMap::new(),
        }
    }

    /// Devuelve `true` si el lote es repetido para la misma ejecución del agente y debe descartarse.
    /// Si no es repetido, actualiza la secuencia y reinicia la marca temporal ante reinicios o huecos.
    pub fn is_duplicate(&mut self, batch: &MetricBatch) -> bool {
        let mut reset_rate_clock = false;

        if let Some(&(prev_start, prev_seq)) = self.last_seq.get(&batch.node_id) {
            if prev_start == batch.agent_start_ms && batch.batch_seq <= prev_seq {
                return true;
            }
            // Al reiniciar el agente o faltar lotes intermedios, no se debe dividir la
            // primera muestra por el hueco acumulado desde el último lote visto.
            if prev_start != batch.agent_start_ms || batch.batch_seq != prev_seq.saturating_add(1) {
                reset_rate_clock = true;
            }
        }

        if reset_rate_clock {
            self.last_timestamp_ms.remove(&batch.node_id);
        }
        self.last_seq.insert(
            batch.node_id.clone(),
            (batch.agent_start_ms, batch.batch_seq),
        );
        false
    }

    /// Procesa un lote completo: descarta duplicados o genera puntos de InfluxDB y `LiveUpdate`.
    pub fn process_batch(&mut self, batch: &MetricBatch) -> Option<AggregatedBatch> {
        if self.is_duplicate(batch) {
            debug!(
                node_id = %batch.node_id,
                agent_start_ms = batch.agent_start_ms,
                batch_seq = batch.batch_seq,
                "discarding duplicate metric batch"
            );
            return None;
        }

        let mut output = AggregatedBatch::default();
        for sample in &batch.samples {
            let dt_s = self.resolve_interval_s(&batch.node_id, sample.timestamp_ms);
            let (mut points, live_update) = self.process_sample(&batch.node_id, sample, dt_s);
            output.points.append(&mut points);
            output.live_updates.push(live_update);
        }
        average_live_telemetry(&mut output.live_updates);

        Some(output)
    }

    /// Bucle asíncrono que consume lotes desde `IngestQueueReceiver` e invoca `on_batch` por cada lote válido.
    pub async fn run<F>(mut self, mut receiver: IngestQueueReceiver, mut on_batch: F)
    where
        F: FnMut(AggregatedBatch),
    {
        info!(
            link_capacity_bps = self.link_capacity_bps,
            "aggregator started"
        );

        while let Some(envelope) = receiver.recv().await {
            if let Some(aggregated) = self.process_batch(&envelope.batch) {
                on_batch(aggregated);
            }
        }

        info!("aggregator stopped");
    }

    /// Calcula la duración real del intervalo en segundos usando `timestamp_ms` consecutivo.
    fn resolve_interval_s(&mut self, node_id: &str, timestamp_ms: i64) -> f64 {
        let dt_s = self
            .last_timestamp_ms
            .get(node_id)
            .copied()
            .and_then(|prev| {
                let diff = timestamp_ms.checked_sub(prev)?;
                if diff > 0 && diff <= MAX_RATE_INTERVAL_MS {
                    #[allow(clippy::cast_precision_loss)]
                    Some(diff as f64 / 1000.0)
                } else {
                    None
                }
            })
            .unwrap_or(DEFAULT_INTERVAL_S);

        if timestamp_ms > 0 {
            self.last_timestamp_ms
                .insert(node_id.to_owned(), timestamp_ms);
        }

        dt_s
    }

    fn process_sample(
        &self,
        node_id: &str,
        sample: &MetricSample,
        dt_s: f64,
    ) -> (Vec<MetricPoint>, LiveUpdate) {
        let ts = sample.timestamp_ms;
        let mut points = Vec::new();
        let mut live = LiveMetrics::default();

        if let Some(cpu) = &sample.cpu {
            // Tabla 4.9: medición `cpu`, tag `core` (`total`, `0`, `1`...) y field `usage_pct`.
            points.push(
                MetricPoint::new("cpu", node_id, ts)
                    .with_tag("core", "total")
                    .with_f64("usage_pct", f64::from(cpu.total_pct)),
            );
            for (core_idx, pct) in cpu.per_core_pct.iter().enumerate() {
                points.push(
                    MetricPoint::new("cpu", node_id, ts)
                        .with_tag("core", core_idx.to_string())
                        .with_f64("usage_pct", f64::from(*pct)),
                );
            }
            live.cpu = Some(LiveCpu {
                total_pct: cpu.total_pct,
                per_core_pct: cpu.per_core_pct.clone(),
            });
        }

        if let Some(load) = &sample.load {
            points.push(
                MetricPoint::new("load", node_id, ts)
                    .with_f64("load1", f64::from(load.load1))
                    .with_f64("load5", f64::from(load.load5))
                    .with_f64("load15", f64::from(load.load15)),
            );
            live.load = Some(*load);
        }

        if let Some(mem) = &sample.memory {
            let ram_used_mb = bytes_to_mb(mem.ram_used_bytes);
            let ram_used_pct = ratio_pct(mem.ram_used_bytes, mem.ram_total_bytes);
            let swap_used_mb = mem.swap_used_bytes.map(bytes_to_mb);

            let mut point = MetricPoint::new("memory", node_id, ts)
                .with_f64("ram_used_mb", ram_used_mb)
                .with_f64("ram_used_pct", ram_used_pct);
            if let Some(swap_mb) = swap_used_mb {
                point = point.with_f64("swap_used_mb", swap_mb);
            }
            points.push(point);

            live.memory = Some(LiveMemory {
                ram_used_mb,
                ram_used_pct,
                swap_used_mb,
            });
        }

        for disk in &sample.disks {
            let used_gb = bytes_to_gb(disk.used_bytes);
            let used_pct = ratio_pct(disk.used_bytes, disk.total_bytes);
            // Tabla 4.9: medición `disk`, tag `mount`.
            points.push(
                MetricPoint::new("disk", node_id, ts)
                    .with_tag("mount", &disk.mount_point)
                    .with_f64("used_gb", used_gb)
                    .with_f64("used_pct", used_pct),
            );
            live.disks.push(LiveDisk {
                mount_point: disk.mount_point.clone(),
                used_gb,
                used_pct,
            });
        }

        for net in &sample.net {
            #[allow(clippy::cast_precision_loss)]
            let rx_bps = (net.rx_bytes as f64 * 8.0) / dt_s;
            #[allow(clippy::cast_precision_loss)]
            let tx_bps = (net.tx_bytes as f64 * 8.0) / dt_s;
            let rx_mbps = rx_bps / 1_000_000.0;
            let tx_mbps = tx_bps / 1_000_000.0;
            // Enlace Ethernet full-duplex: utilización (variable 9) sobre el mayor de ambos sentidos.
            #[allow(clippy::cast_precision_loss)]
            let utilization_pct =
                ((rx_bps.max(tx_bps) / self.link_capacity_bps as f64) * 100.0).clamp(0.0, 100.0);

            points.push(
                MetricPoint::new("net", node_id, ts)
                    .with_tag("iface", &net.iface)
                    .with_f64("rx_mbps", rx_mbps)
                    .with_f64("tx_mbps", tx_mbps)
                    .with_f64("utilization_pct", utilization_pct),
            );
            live.net.push(LiveNet {
                iface: net.iface.clone(),
                rx_mbps,
                tx_mbps,
                utilization_pct,
            });
        }

        for req in &sample.requests {
            let percentiles = if req.total > 0 {
                PercentileCalculator::p50_p95_p99(&req.latency_histogram)
            } else {
                None
            };
            let throughput_rps = f64::from(req.total) / dt_s;
            let error_rate_pct = if req.total > 0 {
                ((f64::from(req.errors) / f64::from(req.total)) * 100.0).clamp(0.0, 100.0)
            } else {
                0.0
            };

            let proto_label = protocol_tag(req.protocol);
            let mut point = MetricPoint::new("requests", node_id, ts)
                .with_tag("protocol", proto_label)
                .with_f64("throughput_rps", throughput_rps)
                .with_f64("error_rate_pct", error_rate_pct)
                .with_u64("total", u64::from(req.total))
                .with_u64("errors", u64::from(req.errors));
            if let Some((p50, p95, p99)) = percentiles {
                point = point
                    .with_f64("p50_ms", p50)
                    .with_f64("p95_ms", p95)
                    .with_f64("p99_ms", p99);
            }
            points.push(point);

            live.requests.push(LiveRequests {
                protocol: req.protocol,
                p50_ms: percentiles.map(|(p50, _, _)| p50),
                p95_ms: percentiles.map(|(_, p95, _)| p95),
                p99_ms: percentiles.map(|(_, _, p99)| p99),
                throughput_rps,
                error_rate_pct,
            });
        }

        if let Some(agent) = &sample.agent {
            let cpu_pct = f64::from(agent.cpu_pct);
            let rss_mb = bytes_to_mb(agent.rss_bytes);
            #[allow(clippy::cast_precision_loss)]
            let telemetry_kbps = (agent.telemetry_tx_bytes as f64 * 8.0) / (dt_s * 1000.0);

            points.push(
                MetricPoint::new("agent_overhead", node_id, ts)
                    .with_f64("cpu_pct", cpu_pct)
                    .with_f64("rss_mb", rss_mb)
                    .with_f64("telemetry_kbps", telemetry_kbps),
            );
            live.overhead = Some(LiveOverhead {
                cpu_pct,
                rss_mb,
                telemetry_kbps,
            });
        }

        let live_update = LiveUpdate {
            node_id: node_id.to_owned(),
            timestamp_ms: ts,
            update: Some(Update::Metrics(live)),
        };

        (points, live_update)
    }
}

/// El agente envía un lote cada varios segundos, así que casi todas las muestras registran 0 bytes enviados.
/// El valor en vivo es la media del lote; los puntos que se guardan conservan el valor de cada muestra.
fn average_live_telemetry(updates: &mut [LiveUpdate]) {
    let mut overheads: Vec<&mut LiveOverhead> = updates
        .iter_mut()
        .filter_map(|u| match u.update.as_mut() {
            Some(Update::Metrics(m)) => m.overhead.as_mut(),
            _ => None,
        })
        .collect();
    if overheads.is_empty() {
        return;
    }
    #[allow(clippy::cast_precision_loss)]
    let mean = overheads.iter().map(|o| o.telemetry_kbps).sum::<f64>() / overheads.len() as f64;
    for overhead in &mut overheads {
        overhead.telemetry_kbps = mean;
    }
}

fn bytes_to_mb(bytes: u64) -> f64 {
    #[allow(clippy::cast_precision_loss)]
    {
        bytes as f64 / (1024.0 * 1024.0)
    }
}

fn bytes_to_gb(bytes: u64) -> f64 {
    #[allow(clippy::cast_precision_loss)]
    {
        bytes as f64 / (1024.0 * 1024.0 * 1024.0)
    }
}

fn ratio_pct(used: u64, total: u64) -> f64 {
    if total == 0 {
        return 0.0;
    }
    #[allow(clippy::cast_precision_loss)]
    {
        ((used as f64 / total as f64) * 100.0).clamp(0.0, 100.0)
    }
}

fn protocol_tag(raw: i32) -> &'static str {
    match Protocol::try_from(raw) {
        Ok(Protocol::Http1) => "http1",
        Ok(Protocol::Grpc) => "grpc",
        _ => "unspecified",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use telemetry_proto::v1::{
        AgentSelfStats, CpuStats, LatencyBucket, MemoryStats, NetIfaceStats, RequestStats,
    };

    fn batch(node_id: &str, start_ms: i64, seq: u64, samples: Vec<MetricSample>) -> MetricBatch {
        MetricBatch {
            node_id: node_id.into(),
            batch_seq: seq,
            agent_start_ms: start_ms,
            samples,
        }
    }

    #[test]
    fn deduplicates_within_same_agent_start_and_resets_on_restart() {
        let mut agg = Aggregator::default();

        assert!(
            agg.process_batch(&batch("node-1", 1000, 1, vec![]))
                .is_some()
        );
        // Repetido exacto.
        assert!(
            agg.process_batch(&batch("node-1", 1000, 1, vec![]))
                .is_none()
        );
        // Secuencia creciente aceptada.
        assert!(
            agg.process_batch(&batch("node-1", 1000, 3, vec![]))
                .is_some()
        );
        // Secuencia anterior a la última vista descartada.
        assert!(
            agg.process_batch(&batch("node-1", 1000, 2, vec![]))
                .is_none()
        );
        // Reinicio del agente (nuevo agent_start_ms): batch_seq = 1 vuelve a aceptarse.
        assert!(
            agg.process_batch(&batch("node-1", 2000, 1, vec![]))
                .is_some()
        );
    }

    #[test]
    fn computes_link_utilization_against_1_gbps_and_real_interval() {
        let mut agg = Aggregator::new(DEFAULT_LINK_CAPACITY_BPS);

        // 12_500_000 bytes en 1 s = 100 Mbps = 10 % de 1 Gbps.
        let s1 = MetricSample {
            timestamp_ms: 10_000,
            net: vec![NetIfaceStats {
                iface: "eth0".into(),
                rx_bytes: 12_500_000,
                tx_bytes: 0,
            }],
            ..Default::default()
        };
        // 12_500_000 bytes en cada sentido durante 2 s (timestamp 12_000) = 50 Mbps por sentido.
        // En enlace full-duplex de 1 Gbps, la utilización es max(50, 50) / 1000 = 5 %.
        let s2 = MetricSample {
            timestamp_ms: 12_000,
            net: vec![NetIfaceStats {
                iface: "eth0".into(),
                rx_bytes: 12_500_000,
                tx_bytes: 12_500_000,
            }],
            ..Default::default()
        };

        let out = agg
            .process_batch(&batch("node-1", 1000, 1, vec![s1, s2]))
            .unwrap();
        assert_eq!(out.live_updates.len(), 2);

        let Update::Metrics(m1) = out.live_updates[0].update.as_ref().unwrap() else {
            panic!("expected LiveMetrics");
        };
        assert!((m1.net[0].rx_mbps - 100.0).abs() < 1e-6);
        assert!((m1.net[0].utilization_pct - 10.0).abs() < 1e-6);

        let Update::Metrics(m2) = out.live_updates[1].update.as_ref().unwrap() else {
            panic!("expected LiveMetrics");
        };
        assert!((m2.net[0].rx_mbps - 50.0).abs() < 1e-6);
        assert!((m2.net[0].tx_mbps - 50.0).abs() < 1e-6);
        assert!((m2.net[0].utilization_pct - 5.0).abs() < 1e-6);

        // Tras un reinicio de 20 s (nuevo agent_start_ms), la primera tasa vuelve a usar dt = 1 s.
        let s_restart = MetricSample {
            timestamp_ms: 32_000,
            net: vec![NetIfaceStats {
                iface: "eth0".into(),
                rx_bytes: 12_500_000,
                tx_bytes: 0,
            }],
            ..Default::default()
        };
        let out_restart = agg
            .process_batch(&batch("node-1", 2000, 1, vec![s_restart]))
            .unwrap();
        let Update::Metrics(m3) = out_restart.live_updates[0].update.as_ref().unwrap() else {
            panic!("expected LiveMetrics");
        };
        assert!((m3.net[0].rx_mbps - 100.0).abs() < 1e-6);

        // Ante un hueco de lotes (batch_seq salta de 1 a 3), también reinicia dt = 1 s.
        let s_gap = MetricSample {
            timestamp_ms: 52_000,
            net: vec![NetIfaceStats {
                iface: "eth0".into(),
                rx_bytes: 12_500_000,
                tx_bytes: 0,
            }],
            ..Default::default()
        };
        let out_gap = agg
            .process_batch(&batch("node-1", 2000, 3, vec![s_gap]))
            .unwrap();
        let Update::Metrics(m4) = out_gap.live_updates[0].update.as_ref().unwrap() else {
            panic!("expected LiveMetrics");
        };
        assert!((m4.net[0].rx_mbps - 100.0).abs() < 1e-6);
    }

    #[test]
    fn computes_percentiles_error_rate_memory_and_overhead() {
        let mut agg = Aggregator::default();
        let sample = MetricSample {
            timestamp_ms: 50_000,
            cpu: Some(CpuStats {
                total_pct: 32.5,
                per_core_pct: vec![30.0, 35.0],
            }),
            memory: Some(MemoryStats {
                ram_used_bytes: 512 * 1024 * 1024,
                ram_total_bytes: 1024 * 1024 * 1024,
                swap_used_bytes: None,
                swap_total_bytes: None,
            }),
            requests: vec![RequestStats {
                protocol: Protocol::Http1 as i32,
                total: 200,
                errors: 10,
                latency_histogram: vec![
                    LatencyBucket {
                        index: 20,
                        count: 150,
                    },
                    LatencyBucket {
                        index: 60,
                        count: 50,
                    },
                ],
            }],
            agent: Some(AgentSelfStats {
                cpu_pct: 0.8,
                rss_bytes: 20 * 1024 * 1024,
                telemetry_tx_bytes: 1_000,
            }),
            ..Default::default()
        };

        let out = agg
            .process_batch(&batch("node-1", 1000, 1, vec![sample]))
            .unwrap();
        // 3 puntos de cpu (total, core 0, core 1) + memory + requests + agent_overhead = 6.
        assert_eq!(out.points.len(), 6);
        assert_eq!(out.points[0].measurement, "cpu");
        assert!(
            out.points[0]
                .tags
                .contains(&("node".into(), "node-1".into()))
        );
        assert!(
            out.points[0]
                .tags
                .contains(&("core".into(), "total".into()))
        );

        let Update::Metrics(metrics) = out.live_updates[0].update.as_ref().unwrap() else {
            panic!("expected LiveMetrics");
        };
        let mem = metrics.memory.as_ref().unwrap();
        assert!((mem.ram_used_mb - 512.0).abs() < 1e-6);
        assert!((mem.ram_used_pct - 50.0).abs() < 1e-6);
        assert_eq!(mem.swap_used_mb, None);

        let req = &metrics.requests[0];
        assert!((req.throughput_rps - 200.0).abs() < 1e-6);
        assert!((req.error_rate_pct - 5.0).abs() < 1e-6);
        assert!(req.p50_ms.unwrap() <= req.p95_ms.unwrap());
        assert!(req.p95_ms.unwrap() <= req.p99_ms.unwrap());

        let overhead = metrics.overhead.as_ref().unwrap();
        assert!((overhead.rss_mb - 20.0).abs() < 1e-6);
        assert!((overhead.telemetry_kbps - 8.0).abs() < 1e-6);
    }

    #[test]
    fn live_telemetry_is_the_batch_mean_and_stored_points_keep_each_sample() {
        let mut agg = Aggregator::default();
        // Solo la primera muestra coincide con el envío del lote anterior.
        let samples = (0..5)
            .map(|i| MetricSample {
                timestamp_ms: 10_000 + i * 1_000,
                agent: Some(AgentSelfStats {
                    telemetry_tx_bytes: if i == 0 { 1_000 } else { 0 },
                    ..Default::default()
                }),
                ..Default::default()
            })
            .collect();
        let out = agg
            .process_batch(&batch("node-1", 1000, 1, samples))
            .unwrap();

        for update in &out.live_updates {
            let Some(Update::Metrics(metrics)) = update.update.as_ref() else {
                panic!("expected LiveMetrics");
            };
            let kbps = metrics.overhead.as_ref().unwrap().telemetry_kbps;
            assert!((kbps - 1.6).abs() < 1e-6, "{kbps}");
        }
        let stored: Vec<String> = out
            .points
            .iter()
            .map(|p| format!("{:?}", p.fields))
            .collect();
        assert!(stored[0].contains("8.0"), "{stored:?}");
        assert!(!stored[4].contains("1.6"), "{stored:?}");
    }
}
