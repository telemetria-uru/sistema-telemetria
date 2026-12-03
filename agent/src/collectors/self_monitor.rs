use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use telemetry_proto::v1::{AgentSelfStats, MetricSample};

use super::cpu::online_cores;
use super::{Collector, percent, read};

/// Variables 12 a 14: CPU, memoria residente y bytes de telemetría del propio agente.
pub struct SelfMonitor {
    tx_bytes: Arc<AtomicU64>,
    ticks_per_second: f64,
    cores: f64,
    prev: Reading,
}

struct Reading {
    at: Instant,
    cpu_ticks: u64,
    tx_bytes: u64,
}

impl Reading {
    fn take(tx_bytes: &AtomicU64) -> Result<Self> {
        Ok(Self {
            at: Instant::now(),
            cpu_ticks: parse_cpu_ticks(&read("/proc/self/stat")?)?,
            tx_bytes: tx_bytes.load(Ordering::Relaxed),
        })
    }
}

impl SelfMonitor {
    pub fn new(tx_bytes: Arc<AtomicU64>) -> Result<Self> {
        Ok(Self {
            ticks_per_second: rustix::param::clock_ticks_per_second() as f64,
            cores: online_cores()? as f64,
            prev: Reading::take(&tx_bytes)?,
            tx_bytes,
        })
    }
}

impl Collector for SelfMonitor {
    fn name(&self) -> &'static str {
        "self"
    }

    fn period(&self) -> Duration {
        Duration::from_secs(1)
    }

    fn collect(&mut self, sample: &mut MetricSample) -> Result<()> {
        let now = Reading::take(&self.tx_bytes)?;
        let cpu_seconds =
            now.cpu_ticks.saturating_sub(self.prev.cpu_ticks) as f64 / self.ticks_per_second;
        let elapsed = now.at.duration_since(self.prev.at).as_secs_f64();
        sample.agent = Some(AgentSelfStats {
            cpu_pct: percent(cpu_seconds, elapsed * self.cores),
            rss_bytes: parse_rss(&read("/proc/self/status")?)?,
            telemetry_tx_bytes: now.tx_bytes - self.prev.tx_bytes,
        });
        self.prev = now;
        Ok(())
    }
}

/// utime + stime de todos los hilos del proceso (campos 14 y 15).
fn parse_cpu_ticks(stat: &str) -> Result<u64> {
    // El nombre del proceso va entre paréntesis y puede contener espacios: se cuenta desde el último ')'.
    let (_, fields) = stat.rsplit_once(')').context("invalid /proc/self/stat")?;
    let mut fields = fields.split_ascii_whitespace().skip(11);
    let mut next = || -> Result<u64> {
        let value = fields.next().context("incomplete /proc/self/stat")?;
        value.parse().context("invalid CPU time in /proc/self/stat")
    };
    Ok(next()? + next()?)
}

fn parse_rss(status: &str) -> Result<u64> {
    let kib: u64 = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|value| value.split_ascii_whitespace().next())
        .context("VmRSS not found in /proc/self/status")?
        .parse()
        .context("invalid VmRSS")?;
    Ok(kib * 1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_time_is_found_after_any_process_name() {
        let stat = "42 (weird) name) S 1 42 42 0 -1 4194560 100 0 0 0 350 150 7 9 20 0 3 0 5 6 7";
        assert_eq!(parse_cpu_ticks(stat).unwrap(), 500);
        assert!(parse_cpu_ticks("42 (agent) S 1 2 3").is_err());
    }

    #[test]
    fn resident_memory_is_converted_to_bytes() {
        let status = "Name:\tagent\nVmHWM:\t  9000 kB\nVmRSS:\t  7168 kB\n";
        assert_eq!(parse_rss(status).unwrap(), 7168 * 1024);
        assert!(parse_rss("Name:\tagent\n").is_err());
    }
}
