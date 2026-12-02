//! Observador externo de recursos de `agente-telemetria` (sección 3.4, issue #38).
//!
//! Mide desde fuera del proceso su uso de CPU (% total del nodo), memoria residente (RSS)
//! y tráfico TCP hacia el servidor central a periodo fijo, escribiendo cada muestra en CSV.

use std::fs;
use std::future::Future;
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow};
use tokio::time::{MissedTickBehavior, interval};

/// Encabezado de columnas del CSV de salida.
pub const CSV_HEADER: &str = "timestamp_ms,node_id,pid,cpu_pct,rss_bytes,rss_mb,tx_bytes_delta,rx_bytes_delta,telemetry_kbps";

/// Configuración de ejecución del observador externo.
#[derive(Debug, Clone)]
pub struct ObserverConfig {
    pub pid: u32,
    pub node_id: String,
    pub interval: Duration,
    pub duration: Option<Duration>,
    pub server_port: Option<u16>,
}

/// Lectura puntual de recursos externos del proceso observado.
#[derive(Debug, Clone, PartialEq)]
pub struct ProcessSample {
    pub timestamp_ms: u64,
    pub node_id: String,
    pub pid: u32,
    pub cpu_pct: f64,
    pub rss_bytes: u64,
    pub rss_mb: f64,
    pub tx_bytes_delta: u64,
    pub rx_bytes_delta: u64,
    pub telemetry_kbps: f64,
}

impl ProcessSample {
    /// Formatea la muestra como una fila CSV.
    #[must_use]
    pub fn to_csv_row(&self) -> String {
        format!(
            "{},{},{},{:.4},{},{:.4},{},{},{:.4}",
            self.timestamp_ms,
            self.node_id,
            self.pid,
            self.cpu_pct,
            self.rss_bytes,
            self.rss_mb,
            self.tx_bytes_delta,
            self.rx_bytes_delta,
            self.telemetry_kbps,
        )
    }
}

/// Contadores acumulados de bytes enviados y recibidos por sockets TCP del proceso.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NetTotals {
    pub tx_bytes: u64,
    pub rx_bytes: u64,
}

/// Extrae `utime + stime` (en ticks de reloj) desde `/proc/<pid>/stat`.
pub fn parse_proc_pid_stat(content: &str) -> Result<u64> {
    // El nombre del proceso va entre paréntesis y puede incluir espacios o paréntesis.
    let close_paren = content
        .rfind(')')
        .ok_or_else(|| anyhow!("malformed /proc/<pid>/stat: missing closing parenthesis"))?;
    let rest = content
        .get(close_paren + 1..)
        .ok_or_else(|| anyhow!("malformed /proc/<pid>/stat: truncated after comm"))?;
    let fields: Vec<&str> = rest.split_whitespace().collect();

    // Tras ')', el índice 0 es el estado (campo 3); utime es campo 14 (idx 11) y stime 15 (idx 12).
    let utime: u64 = fields
        .get(11)
        .ok_or_else(|| anyhow!("malformed /proc/<pid>/stat: missing utime"))?
        .parse()
        .context("invalid utime in /proc/<pid>/stat")?;
    let stime: u64 = fields
        .get(12)
        .ok_or_else(|| anyhow!("malformed /proc/<pid>/stat: missing stime"))?
        .parse()
        .context("invalid stime in /proc/<pid>/stat")?;

    Ok(utime.saturating_add(stime))
}

/// Extrae el total acumulado de ticks de CPU del sistema desde la primera línea de `/proc/stat`.
pub fn parse_system_cpu_total(content: &str) -> Result<u64> {
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("cpu ") {
            let mut total: u64 = 0;
            let mut count = 0usize;
            for part in rest.split_whitespace() {
                let value: u64 = part.parse().context("invalid cpu tick in /proc/stat")?;
                total = total.saturating_add(value);
                count += 1;
            }
            if count == 0 {
                return Err(anyhow!("malformed /proc/stat: empty aggregate cpu line"));
            }
            return Ok(total);
        }
    }
    Err(anyhow!("malformed /proc/stat: missing aggregate cpu line"))
}

/// Extrae `VmRSS` desde `/proc/<pid>/status` y lo devuelve en bytes.
pub fn parse_proc_status_rss_bytes(content: &str) -> Result<u64> {
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kib: u64 = rest
                .split_whitespace()
                .next()
                .ok_or_else(|| anyhow!("malformed VmRSS line in /proc/<pid>/status"))?
                .parse()
                .context("invalid VmRSS value in /proc/<pid>/status")?;
            return Ok(kib.saturating_mul(1024));
        }
    }
    Err(anyhow!("missing VmRSS in /proc/<pid>/status"))
}

/// Calcula el porcentaje de CPU respecto a la capacidad total del nodo (0 a 100).
#[must_use]
pub fn compute_cpu_pct(
    prev_proc_ticks: u64,
    curr_proc_ticks: u64,
    prev_total_ticks: u64,
    curr_total_ticks: u64,
) -> f64 {
    let delta_proc = curr_proc_ticks.saturating_sub(prev_proc_ticks);
    let delta_total = curr_total_ticks.saturating_sub(prev_total_ticks);
    if delta_proc == 0 || delta_total == 0 {
        return 0.0;
    }
    #[allow(clippy::cast_precision_loss)]
    let pct = (delta_proc as f64 / delta_total as f64) * 100.0;
    pct.clamp(0.0, 100.0)
}

/// Comprueba si una línea de cabecera de `ss -tinp` pertenece al PID indicado.
fn header_matches_pid(header: &str, pid: u32) -> bool {
    let needle = format!("pid={pid}");
    header.match_indices(&needle).any(|(idx, _)| {
        let after = header.as_bytes().get(idx + needle.len());
        !matches!(after, Some(b'0'..=b'9'))
    })
}

/// Extrae el valor numérico de un token `clave:<entero>` en la línea de detalle de `ss -tinp`.
fn extract_ss_counter(detail: &str, key: &str) -> Option<u64> {
    for token in detail.split_whitespace() {
        if let Some(raw) = token.strip_prefix(key)
            && let Ok(value) = raw.parse::<u64>()
        {
            return Some(value);
        }
    }
    None
}

/// Suma `bytes_sent` y `bytes_received` de la salida de `ss -tinp` para el PID y puerto dados.
#[must_use]
pub fn parse_ss_socket_bytes(output: &str, pid: u32, server_port: Option<u16>) -> NetTotals {
    let lines: Vec<&str> = output.lines().collect();
    let mut totals = NetTotals::default();
    let mut idx = 0;

    while idx < lines.len() {
        let header = lines[idx];
        let matches_pid = header_matches_pid(header, pid);
        let matches_port = match server_port {
            None => true,
            Some(port) => {
                // La columna 4 de `ss -tinp` es el extremo remoto (ej. 192.168.10.10:50051).
                let peer = header.split_whitespace().nth(4).unwrap_or("");
                peer.ends_with(&format!(":{port}"))
            }
        };

        if matches_pid && matches_port {
            if let Some(detail) = lines.get(idx + 1) {
                if let Some(sent) = extract_ss_counter(detail, "bytes_sent:") {
                    totals.tx_bytes = totals.tx_bytes.saturating_add(sent);
                }
                if let Some(recv) = extract_ss_counter(detail, "bytes_received:") {
                    totals.rx_bytes = totals.rx_bytes.saturating_add(recv);
                }
            }
            idx += 2;
        } else {
            idx += 1;
        }
    }

    totals
}

/// Calcula el incremento de bytes manejando reconexiones de sockets sin subdesbordar.
#[must_use]
pub fn compute_net_delta(prev: NetTotals, curr: NetTotals) -> (u64, u64) {
    let tx_delta = if curr.tx_bytes >= prev.tx_bytes {
        curr.tx_bytes - prev.tx_bytes
    } else {
        curr.tx_bytes
    };
    let rx_delta = if curr.rx_bytes >= prev.rx_bytes {
        curr.rx_bytes - prev.rx_bytes
    } else {
        curr.rx_bytes
    };
    (tx_delta, rx_delta)
}

/// Busca el PID más reciente cuyo `/proc/<pid>/comm` coincide con `process_name`.
pub fn find_pid_by_name(process_name: &str, proc_root: &Path) -> Result<Option<u32>> {
    let truncated: String = process_name.chars().take(15).collect();
    let mut latest: Option<u32> = None;

    for entry in fs::read_dir(proc_root).context("failed to read /proc")? {
        let Ok(entry) = entry else {
            continue;
        };
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let Ok(pid) = name.parse::<u32>() else {
            continue;
        };
        let Ok(comm) = fs::read_to_string(entry.path().join("comm")) else {
            continue;
        };
        let comm = comm.trim();
        // En Linux, /proc/<pid>/comm trunca nombres largos a 15 caracteres.
        if comm == process_name || comm == truncated {
            latest = Some(latest.map_or(pid, |current| current.max(pid)));
        }
    }

    Ok(latest)
}

/// Consulta los contadores TCP del proceso invocando `ss -tinp` sin intérprete de comandos.
fn read_ss_net_totals(pid: u32, server_port: Option<u16>) -> NetTotals {
    let Ok(output) = Command::new("ss").arg("-tinp").output() else {
        return NetTotals::default();
    };
    if !output.status.success() {
        return NetTotals::default();
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_ss_socket_bytes(&stdout, pid, server_port)
}

/// Lee ticks del proceso, ticks totales del sistema, RSS en bytes y totales de red.
pub fn read_process_snapshot(
    pid: u32,
    server_port: Option<u16>,
    proc_root: &Path,
) -> Result<(u64, u64, u64, NetTotals)> {
    let pid_dir = proc_root.join(pid.to_string());
    let proc_stat = fs::read_to_string(pid_dir.join("stat"))
        .with_context(|| format!("failed to read /proc/{pid}/stat"))?;
    let sys_stat =
        fs::read_to_string(proc_root.join("stat")).context("failed to read /proc/stat")?;
    let proc_status = fs::read_to_string(pid_dir.join("status"))
        .with_context(|| format!("failed to read /proc/{pid}/status"))?;

    let proc_ticks = parse_proc_pid_stat(&proc_stat)?;
    let total_ticks = parse_system_cpu_total(&sys_stat)?;
    let rss_bytes = parse_proc_status_rss_bytes(&proc_status)?;
    let net_totals = read_ss_net_totals(pid, server_port);

    Ok((proc_ticks, total_ticks, rss_bytes, net_totals))
}

fn current_unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Ejecuta el muestreo a periodo fijo y escribe cada muestra en `output` hasta completar
/// `config.duration`, recibir `shutdown` o finalizar el proceso observado.
pub async fn observe_process<W, F>(
    config: &ObserverConfig,
    output: &mut W,
    shutdown: F,
) -> Result<u64>
where
    W: Write,
    F: Future<Output = ()>,
{
    let proc_root = Path::new("/proc");
    writeln!(output, "{CSV_HEADER}")?;
    output.flush()?;

    let (mut prev_proc_ticks, mut prev_total_ticks, _, mut prev_net) =
        read_process_snapshot(config.pid, config.server_port, proc_root)?;

    let start = Instant::now();
    let mut prev_instant = start;
    let mut ticker = interval(config.interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    // Descarta el primer tick inmediato de tokio::time::interval.
    ticker.tick().await;

    let mut samples_written: u64 = 0;
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => break,
            _ = ticker.tick() => {}
        }

        let now = Instant::now();
        let dt_s = now.duration_since(prev_instant).as_secs_f64().max(1e-6);

        let Ok((curr_proc_ticks, curr_total_ticks, rss_bytes, curr_net)) =
            read_process_snapshot(config.pid, config.server_port, proc_root)
        else {
            // El proceso observado terminó durante la ventana.
            break;
        };

        let cpu_pct = compute_cpu_pct(
            prev_proc_ticks,
            curr_proc_ticks,
            prev_total_ticks,
            curr_total_ticks,
        );
        let (tx_bytes_delta, rx_bytes_delta) = compute_net_delta(prev_net, curr_net);
        #[allow(clippy::cast_precision_loss)]
        let telemetry_kbps = (tx_bytes_delta as f64 * 8.0) / (dt_s * 1000.0);
        #[allow(clippy::cast_precision_loss)]
        let rss_mb = rss_bytes as f64 / (1024.0 * 1024.0);

        let sample = ProcessSample {
            timestamp_ms: current_unix_time_ms(),
            node_id: config.node_id.clone(),
            pid: config.pid,
            cpu_pct,
            rss_bytes,
            rss_mb,
            tx_bytes_delta,
            rx_bytes_delta,
            telemetry_kbps,
        };

        writeln!(output, "{}", sample.to_csv_row())?;
        output.flush()?;

        samples_written += 1;
        prev_proc_ticks = curr_proc_ticks;
        prev_total_ticks = curr_total_ticks;
        prev_net = curr_net;
        prev_instant = now;

        if let Some(limit) = config.duration
            && now.duration_since(start) >= limit
        {
            break;
        }
    }

    Ok(samples_written)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_proc_pid_stat_handles_spaces_and_parentheses_in_comm() {
        let line =
            "4242 (agente (sim) 1) S 1 4242 4242 0 -1 4194304 10 0 0 0 120 35 0 0 20 0 1 0 100";
        assert_eq!(parse_proc_pid_stat(line).unwrap(), 155);
    }

    #[test]
    fn parse_system_cpu_total_sums_aggregate_row() {
        let proc_stat = "cpu  100 20 30 400 5 1 2 0 0 0\ncpu0 50 10 15 200 2 1 1 0 0 0\n";
        assert_eq!(parse_system_cpu_total(proc_stat).unwrap(), 558);
    }

    #[test]
    fn parse_proc_status_rss_bytes_converts_kib_to_bytes() {
        let status = "Name:\tagente-telemetr\nVmPeak:\t120000 kB\nVmRSS:\t24576 kB\n";
        assert_eq!(parse_proc_status_rss_bytes(status).unwrap(), 24_576 * 1024);
    }

    #[test]
    fn compute_cpu_pct_respects_bounds_and_zero_delta() {
        assert!((compute_cpu_pct(100, 105, 1000, 1500) - 1.0).abs() < 1e-9);
        assert_eq!(compute_cpu_pct(100, 100, 1000, 1500), 0.0);
        assert_eq!(compute_cpu_pct(100, 120, 1000, 1000), 0.0);
        assert_eq!(compute_cpu_pct(200, 100, 1000, 1500), 0.0);
    }

    #[test]
    fn parse_ss_socket_bytes_filters_by_pid_and_server_port() {
        let sample_ss = [
            "State  Recv-Q Send-Q Local Address:Port   Peer Address:Port Process",
            r#"ESTAB  0      0      10.0.0.2:48210       10.0.0.10:50051   users:(("agente-telemetr",pid=1234,fd=7))"#,
            "       cubic wscale:7,7 rto:204 bytes_sent:8192 bytes_acked:8192 bytes_received:1024 segs_out:12",
            r#"ESTAB  0      0      10.0.0.2:48212       10.0.0.10:8080    users:(("agente-telemetr",pid=1234,fd=8))"#,
            "       cubic wscale:7,7 bytes_sent:99999 bytes_received:99999",
            r#"ESTAB  0      0      10.0.0.2:49000       10.0.0.10:50051   users:(("other-proc",pid=12345,fd=5))"#,
            "       cubic wscale:7,7 bytes_sent:50000 bytes_received:50000",
        ]
        .join("\n");

        let totals = parse_ss_socket_bytes(&sample_ss, 1234, Some(50051));
        assert_eq!(
            totals,
            NetTotals {
                tx_bytes: 8192,
                rx_bytes: 1024,
            }
        );
    }

    #[test]
    fn compute_net_delta_handles_socket_reconnect_without_underflow() {
        assert_eq!(
            compute_net_delta(
                NetTotals {
                    tx_bytes: 1000,
                    rx_bytes: 200,
                },
                NetTotals {
                    tx_bytes: 1600,
                    rx_bytes: 350,
                },
            ),
            (600, 150)
        );
        assert_eq!(
            compute_net_delta(
                NetTotals {
                    tx_bytes: 5000,
                    rx_bytes: 1200,
                },
                NetTotals {
                    tx_bytes: 400,
                    rx_bytes: 80,
                },
            ),
            (400, 80)
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "current_thread")]
    async fn observe_current_process_writes_valid_csv() {
        let config = ObserverConfig {
            pid: std::process::id(),
            node_id: "test-node".to_owned(),
            interval: Duration::from_millis(50),
            duration: Some(Duration::from_millis(120)),
            server_port: Some(50051),
        };

        let mut buffer = Vec::new();
        let count = observe_process(&config, &mut buffer, std::future::pending())
            .await
            .unwrap();

        assert!(count >= 2);
        let text = String::from_utf8(buffer).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], CSV_HEADER);
        assert_eq!(lines.len() as u64, count + 1);

        for row in &lines[1..] {
            let cols: Vec<&str> = row.split(',').collect();
            assert_eq!(cols.len(), 9);
            assert_eq!(cols[1], "test-node");
            assert_eq!(cols[2].parse::<u32>().unwrap(), std::process::id());
            assert!(cols[3].parse::<f64>().unwrap() >= 0.0);
            assert!(cols[4].parse::<u64>().unwrap() > 0);
        }
    }
}
