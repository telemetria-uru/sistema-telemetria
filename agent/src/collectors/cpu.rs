use std::time::Duration;

use anyhow::{Context, Result, bail};
use telemetry_proto::v1::{CpuStats, MetricSample};

use super::{Collector, percent, read};

const PATH: &str = "/proc/stat";

/// Variable 1: uso de CPU total y por núcleo, por diferencia entre dos lecturas de /proc/stat.
pub struct CpuCollector {
    prev: CpuTimes,
}

impl CpuCollector {
    pub fn new() -> Result<Self> {
        Ok(Self {
            prev: CpuTimes::parse(&read(PATH)?)?,
        })
    }
}

impl Collector for CpuCollector {
    fn name(&self) -> &'static str {
        "cpu"
    }

    fn period(&self) -> Duration {
        Duration::from_secs(1)
    }

    fn collect(&mut self, sample: &mut MetricSample) -> Result<()> {
        let now = CpuTimes::parse(&read(PATH)?)?;
        sample.cpu = Some(now.usage_since(&self.prev));
        self.prev = now;
        Ok(())
    }
}

/// Tiempos acumulados desde el arranque, en ticks.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
struct Times {
    busy: u64,
    idle: u64,
}

impl Times {
    fn parse(fields: &str) -> Result<Self> {
        // user nice system idle iowait irq softirq steal; guest y guest_nice ya están en user y nice.
        let mut values = [0u64; 8];
        let mut count = 0;
        for (value, field) in values.iter_mut().zip(fields.split_ascii_whitespace()) {
            *value = field.parse().context("invalid CPU time")?;
            count += 1;
        }
        if count < 4 {
            bail!("incomplete CPU line");
        }
        let [user, nice, system, idle, iowait, irq, softirq, steal] = values;
        Ok(Self {
            busy: user + nice + system + irq + softirq + steal,
            idle: idle + iowait,
        })
    }

    fn usage_since(self, prev: Self) -> f32 {
        // El núcleo puede corregir iowait hacia atrás: una diferencia negativa cuenta como cero.
        let busy = self.busy.saturating_sub(prev.busy) as f64;
        let idle = self.idle.saturating_sub(prev.idle) as f64;
        percent(busy, busy + idle)
    }
}

#[derive(Debug, Default)]
struct CpuTimes {
    total: Times,
    /// Por número de núcleo; `None` si está desactivado.
    cores: Vec<Option<Times>>,
}

impl CpuTimes {
    fn parse(stat: &str) -> Result<Self> {
        let mut times = Self::default();
        let mut has_total = false;
        for line in stat.lines() {
            let Some((label, fields)) = line
                .strip_prefix("cpu")
                .and_then(|rest| rest.split_once(' '))
            else {
                continue;
            };
            if label.is_empty() {
                times.total = Times::parse(fields)?;
                has_total = true;
            } else {
                let core: usize = label.parse().context("invalid core number")?;
                if core >= times.cores.len() {
                    times.cores.resize(core + 1, None);
                }
                times.cores[core] = Some(Times::parse(fields)?);
            }
        }
        if !has_total {
            bail!("no aggregate CPU line in {PATH}");
        }
        Ok(times)
    }

    fn usage_since(&self, prev: &Self) -> CpuStats {
        let core_usage = |(core, now): (usize, &Option<Times>)| {
            let prev = prev.cores.get(core).copied().flatten();
            now.zip(prev)
                .map_or(0.0, |(now, prev)| now.usage_since(prev))
        };
        CpuStats {
            total_pct: self.total.usage_since(prev.total),
            per_core_pct: self.cores.iter().enumerate().map(core_usage).collect(),
        }
    }
}

/// Núcleos activos del nodo. No se usa `available_parallelism`, que respeta los límites del proceso.
pub(super) fn online_cores() -> Result<usize> {
    let times = CpuTimes::parse(&read(PATH)?)?;
    Ok(times.cores.iter().flatten().count().max(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    const BEFORE: &str = "\
cpu  100 0 100 800 0 0 0 0 0 0
cpu0 50 0 50 400 0 0 0 0 0 0
cpu1 50 0 50 400 0 0 0 0 0 0
intr 12345
ctxt 678
";

    #[test]
    fn usage_is_the_difference_between_two_readings() {
        let after = "\
cpu  130 10 120 910 10 5 5 20 99 99
cpu0 130 0 70 400 0 0 0 0 0 0
cpu1 50 0 50 500 0 0 0 0 0 0
";
        let usage = CpuTimes::parse(after)
            .unwrap()
            .usage_since(&CpuTimes::parse(BEFORE).unwrap());
        // Ocupado: 30+10+20+5+5+20 = 90; inactivo: 110+10 = 120. guest no se suma dos veces.
        assert!((usage.total_pct - 100.0 * 90.0 / 210.0).abs() < 0.01);
        assert_eq!(usage.per_core_pct, [100.0, 0.0]);
    }

    #[test]
    fn position_is_the_core_number_even_with_offline_cores() {
        let before = CpuTimes::parse(BEFORE).unwrap();
        let after = "cpu  200 0 100 800 0 0 0 0\ncpu1 100 0 50 450 0 0 0 0\ncpu3 9 0 9 9 0 0 0 0\n";
        let usage = CpuTimes::parse(after).unwrap().usage_since(&before);
        assert_eq!(usage.per_core_pct, [0.0, 50.0, 0.0, 0.0]);
    }

    #[test]
    fn counters_going_backwards_do_not_break_the_percentage() {
        let before = CpuTimes::parse("cpu 100 0 0 100 50 0 0 0\n").unwrap();
        let after = CpuTimes::parse("cpu 110 0 0 110 20 0 0 0\n").unwrap();
        let usage = after.usage_since(&before).total_pct;
        assert_eq!(usage, 100.0);
        assert_eq!(after.usage_since(&after).total_pct, 0.0);
    }

    #[test]
    fn malformed_input_is_an_error() {
        for text in [
            "",
            "intr 1 2 3\n",
            "cpu 1 2\n",
            "cpu a b c d\n",
            "cpux 1 2 3 4\n",
        ] {
            assert!(CpuTimes::parse(text).is_err(), "{text:?}");
        }
    }
}
