use std::time::Duration;

use anyhow::{Context, Result};
use telemetry_proto::v1::{MemoryStats, MetricSample};

use super::{Collector, read};

/// La swap se incluye en una de cada cinco lecturas (cada 5 s).
const SWAP_EVERY: u32 = 5;

/// Variables 3 (RAM, cada 1 s) y 4 (swap, cada 5 s).
#[derive(Default)]
pub struct MemoryCollector {
    readings: u32,
}

impl Collector for MemoryCollector {
    fn name(&self) -> &'static str {
        "memory"
    }

    fn period(&self) -> Duration {
        Duration::from_secs(1)
    }

    fn collect(&mut self, sample: &mut MetricSample) -> Result<()> {
        let with_swap = self.readings == 0;
        sample.memory = Some(parse(&read("/proc/meminfo")?, with_swap)?);
        self.readings = (self.readings + 1) % SWAP_EVERY;
        Ok(())
    }
}

fn parse(meminfo: &str, with_swap: bool) -> Result<MemoryStats> {
    let field = |name: &str| -> Result<u64> {
        let kib: u64 = meminfo
            .lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
            .and_then(|value| value.split_ascii_whitespace().next())
            .with_context(|| format!("{name} not found in /proc/meminfo"))?
            .parse()
            .with_context(|| format!("invalid {name}"))?;
        Ok(kib * 1024)
    };
    let total = field("MemTotal")?;
    // Igual que `free`: la caché que el núcleo puede liberar no cuenta como ocupada.
    let used = total.saturating_sub(field("MemAvailable")?);
    let (swap_used, swap_total) = if with_swap {
        let total = field("SwapTotal")?;
        (Some(total.saturating_sub(field("SwapFree")?)), Some(total))
    } else {
        (None, None)
    };
    Ok(MemoryStats {
        ram_used_bytes: used,
        ram_total_bytes: total,
        swap_used_bytes: swap_used,
        swap_total_bytes: swap_total,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const MEMINFO: &str = "\
MemTotal:        8000000 kB
MemFree:          500000 kB
MemAvailable:    6000000 kB
SwapCached:            7 kB
SwapTotal:       2000000 kB
SwapFree:        1500000 kB
";

    #[test]
    fn used_memory_excludes_reclaimable_cache() {
        let memory = parse(MEMINFO, true).unwrap();
        assert_eq!(memory.ram_total_bytes, 8_000_000 * 1024);
        assert_eq!(memory.ram_used_bytes, 2_000_000 * 1024);
        assert_eq!(memory.swap_total_bytes, Some(2_000_000 * 1024));
        assert_eq!(memory.swap_used_bytes, Some(500_000 * 1024));
    }

    #[test]
    fn swap_is_absent_when_it_is_not_captured() {
        let memory = parse(MEMINFO, false).unwrap();
        assert_eq!(
            (memory.swap_used_bytes, memory.swap_total_bytes),
            (None, None)
        );
    }

    #[test]
    fn missing_fields_are_an_error() {
        assert!(parse("MemTotal: 100 kB\n", false).is_err());
        assert!(parse("", false).is_err());
    }
}
