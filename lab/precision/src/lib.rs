//! Error relativo de las variables 1, 3 y 8 del agente frente a `sar` (Tabla 4.2, issue #41).

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail, ensure};

/// Meta de la Tabla 4.2: error relativo menor a 5 %.
pub const TARGET_PCT: f64 = 5.0;

/// Parte de las muestras esperadas (una por segundo) que debe tener un bloque para contarlo.
const MIN_COVERAGE: f64 = 0.9;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Metric {
    Cpu,
    Ram,
    NetRx,
    NetTx,
}

impl Metric {
    pub const ALL: [Self; 4] = [Self::Cpu, Self::Ram, Self::NetRx, Self::NetTx];

    /// Nombre en los resultados: medición y field de la Tabla 4.9.
    pub fn name(self) -> &'static str {
        match self {
            Self::Cpu => "cpu.usage_pct",
            Self::Ram => "memory.ram_used_mb",
            Self::NetRx => "net.rx_mbps",
            Self::NetTx => "net.tx_mbps",
        }
    }

    /// Número de la variable en la tesis.
    pub fn variable(self) -> u8 {
        match self {
            Self::Cpu => 1,
            Self::Ram => 3,
            Self::NetRx | Self::NetTx => 8,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Reading {
    pub time_ms: i64,
    pub value: f64,
}

pub type Series = BTreeMap<Metric, Vec<Reading>>;

/// Salidas de `capture-reference.sh`.
pub struct ReferenceFiles<'a> {
    pub cpu: &'a str,
    pub memory: &'a str,
    pub net: &'a str,
    pub mem_total_kb: &'a str,
}

pub fn parse_reference(files: &ReferenceFiles) -> Result<Series> {
    let mem_total_kb: f64 = files
        .mem_total_kb
        .trim()
        .parse()
        .context("invalid mem_total_kb")?;
    // El agente no cuenta iowait como uso de CPU.
    let cpu = parse_sar(files.cpu, ["%idle", "%iowait"], |[idle, iowait]| {
        100.0 - idle - iowait
    })
    .context("cpu.csv")?;
    // `kbmemused` de sar resta la caché de otra forma; con `kbavail` se usa la definición de `free` y del agente.
    // El servidor guarda ram_used_mb en MiB.
    let ram = parse_sar(files.memory, ["kbavail"], |[available]| {
        (mem_total_kb - available) / 1024.0
    })
    .context("memory.csv")?;
    // sar informa en KiB/s y el servidor guarda 10^6 bits/s.
    let to_mbps = |kib: f64| kib * 1024.0 * 8.0 / 1e6;
    let rx = parse_sar(files.net, ["rxkB/s"], |[rx]| to_mbps(rx)).context("net.csv")?;
    let tx = parse_sar(files.net, ["txkB/s"], |[tx]| to_mbps(tx)).context("net.csv")?;
    Ok(BTreeMap::from([
        (Metric::Cpu, cpu),
        (Metric::Ram, ram),
        (Metric::NetRx, rx),
        (Metric::NetTx, tx),
    ]))
}

/// Salida de `sadf -d -U`: campos separados por `;` y encabezado que empieza por `#`.
fn parse_sar<const N: usize>(
    text: &str,
    names: [&str; N],
    value: impl Fn([f64; N]) -> f64,
) -> Result<Vec<Reading>> {
    let mut columns: Option<(usize, [usize; N])> = None;
    let mut readings = Vec::new();
    for line in text.lines().filter(|line| !line.trim().is_empty()) {
        // Si el nodo se reinicia, los contadores empiezan de cero y la captura no sirve.
        ensure!(
            !line.contains("LINUX-RESTART"),
            "the node restarted during the capture"
        );
        if let Some(header) = line.strip_prefix('#') {
            let header: Vec<_> = header.split(';').map(str::trim).collect();
            let position = |name: &str| {
                header
                    .iter()
                    .position(|column| *column == name)
                    .with_context(|| format!("column {name} not found"))
            };
            let mut indexes = [0; N];
            for (index, name) in indexes.iter_mut().zip(names) {
                *index = position(name)?;
            }
            columns = Some((position("timestamp")?, indexes));
            continue;
        }
        let (time, indexes) = columns.context("missing header")?;
        let fields: Vec<_> = line.split(';').collect();
        let field = |index: usize| -> Result<&str> {
            Ok(fields.get(index).context("incomplete line")?.trim())
        };
        let seconds: i64 = field(time)?.parse().context("invalid timestamp")?;
        let mut values = [0.0; N];
        for (value, index) in values.iter_mut().zip(indexes) {
            *value = parse_value(field(index)?)?;
        }
        readings.push(Reading {
            time_ms: seconds * 1000,
            value: value(values),
        });
    }
    ensure!(!readings.is_empty(), "no readings");
    Ok(readings)
}

/// Salida de `export-agent.sh`: CSV de InfluxDB con las columnas time_ms, metric y value.
pub fn parse_agent(text: &str) -> Result<Series> {
    let mut lines = text.lines().map(str::trim_end).filter(|l| !l.is_empty());
    let header: Vec<_> = lines
        .next()
        .context("empty agent export: check the node, the interface and the time range")?
        .split(',')
        .collect();
    let position = |name: &str| {
        header
            .iter()
            .position(|column| *column == name)
            .with_context(|| format!("column {name} not found in the agent export"))
    };
    let (time, metric, value) = (
        position("time_ms")?,
        position("metric")?,
        position("value")?,
    );
    let mut series = Series::new();
    for line in lines {
        let fields: Vec<_> = line.split(',').collect();
        ensure!(
            fields.len() == header.len(),
            "unexpected line in the agent export: {line}"
        );
        let Some(metric) = Metric::ALL.into_iter().find(|m| m.name() == fields[metric]) else {
            bail!("unknown metric {}", fields[metric]);
        };
        series.entry(metric).or_default().push(Reading {
            time_ms: fields[time].parse().context("invalid time_ms")?,
            value: parse_value(fields[value])?,
        });
    }
    Ok(series)
}

fn parse_value(text: &str) -> Result<f64> {
    let value: f64 = text
        .parse()
        .with_context(|| format!("invalid value {text:?}"))?;
    ensure!(value.is_finite(), "invalid value {text:?}");
    Ok(value)
}

#[derive(Debug, Clone, PartialEq)]
pub struct Comparison {
    pub metric: Metric,
    /// Bloques comparados.
    pub blocks: usize,
    /// Bloques descartados por falta de muestras o porque la referencia es cero.
    pub skipped: usize,
    pub agent_mean: f64,
    pub reference_mean: f64,
    pub mean_error_pct: f64,
    pub max_error_pct: f64,
}

impl Comparison {
    pub fn meets_target(&self) -> bool {
        self.mean_error_pct < TARGET_PCT
    }
}

/// Compara promedios por bloque y no segundo a segundo: el agente y sar leen en instantes distintos,
/// y con carga variable ese desfase parecería un error de medición.
pub fn compare(
    metric: Metric,
    agent: &[Reading],
    reference: &[Reading],
    block_s: u32,
) -> Result<Comparison> {
    ensure!(block_s > 0, "the block must last at least 1 s");
    let (agent_start, agent_end) = range(agent).context("no agent readings")?;
    let (ref_start, ref_end) = range(reference).context("no reference readings")?;
    let (start, end) = (agent_start.max(ref_start), agent_end.min(ref_end));
    let block_ms = i64::from(block_s) * 1000;
    // Solo bloques completos dentro del tramo común.
    let count = usize::try_from((end - start + 1000) / block_ms).unwrap_or(0);
    ensure!(
        count > 0,
        "agent and reference share less than one {block_s} s block"
    );

    let agent = block_means(agent, start, block_ms, count);
    let reference = block_means(reference, start, block_ms, count);
    let pairs: Vec<(f64, f64)> = agent
        .into_iter()
        .zip(reference)
        .filter_map(|(agent, reference)| agent.zip(reference))
        .filter(|(_, reference)| *reference > 0.0)
        .collect();
    ensure!(
        !pairs.is_empty(),
        "no block has enough readings and a reference above zero"
    );

    let blocks = pairs.len();
    let mean = |values: &mut dyn Iterator<Item = f64>| values.sum::<f64>() / blocks as f64;
    let errors: Vec<f64> = pairs
        .iter()
        .map(|(agent, reference)| 100.0 * (agent - reference).abs() / reference)
        .collect();
    Ok(Comparison {
        metric,
        blocks,
        skipped: count - blocks,
        agent_mean: mean(&mut pairs.iter().map(|pair| pair.0)),
        reference_mean: mean(&mut pairs.iter().map(|pair| pair.1)),
        mean_error_pct: mean(&mut errors.iter().copied()),
        max_error_pct: errors.iter().copied().fold(0.0, f64::max),
    })
}

fn range(readings: &[Reading]) -> Option<(i64, i64)> {
    let times = || readings.iter().map(|reading| reading.time_ms);
    Some((times().min()?, times().max()?))
}

/// Promedio de cada bloque; `None` si le faltan demasiadas muestras.
fn block_means(readings: &[Reading], start: i64, block_ms: i64, count: usize) -> Vec<Option<f64>> {
    let mut blocks = vec![(0.0, 0u32); count];
    for reading in readings.iter().filter(|reading| reading.time_ms >= start) {
        let index = usize::try_from((reading.time_ms - start) / block_ms).unwrap_or(usize::MAX);
        if let Some((sum, samples)) = blocks.get_mut(index) {
            *sum += reading.value;
            *samples += 1;
        }
    }
    let needed = block_ms as f64 / 1000.0 * MIN_COVERAGE;
    blocks
        .into_iter()
        .map(|(sum, samples)| (f64::from(samples) >= needed).then(|| sum / f64::from(samples)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn readings(start_ms: i64, values: impl IntoIterator<Item = f64>) -> Vec<Reading> {
        values
            .into_iter()
            .zip(0..)
            .map(|(value, i)| Reading {
                time_ms: start_ms + i * 1000,
                value,
            })
            .collect()
    }

    #[test]
    fn reference_uses_the_agent_definitions_and_units() {
        let series = parse_reference(&ReferenceFiles {
            cpu: "# interval;timestamp;CPU;%usr;%iowait;%idle\n1;1000;-1;20.00;5.00;70.00\n",
            memory: "# interval;timestamp;kbmemfree;kbavail;kbmemused\n1;1000;1024;3072;2048\n",
            net: "# interval;timestamp;IFACE;rxkB/s;txkB/s\n1;1000;eth0;1000.00;125.00\n",
            mem_total_kb: "8192\n",
        })
        .unwrap();
        let value = |metric| series[&metric][0].value;
        assert_eq!(series[&Metric::Cpu][0].time_ms, 1_000_000);
        assert!((value(Metric::Cpu) - 25.0).abs() < 1e-9);
        assert!((value(Metric::Ram) - 5.0).abs() < 1e-9);
        assert!((value(Metric::NetRx) - 8.192).abs() < 1e-9);
        assert!((value(Metric::NetTx) - 1.024).abs() < 1e-9);
    }

    #[test]
    fn a_restart_invalidates_the_capture() {
        let text = "# interval;timestamp;%idle\n1;1000;90.00\n-1;1001;LINUX-RESTART\n";
        let error = parse_sar(text, ["%idle"], |[idle]| idle).unwrap_err();
        assert!(error.to_string().contains("restarted"));
    }

    #[test]
    fn reads_the_influxdb_export() {
        let text = ",result,table,time_ms,metric,value\r\n\
                    ,_result,0,1500,cpu.usage_pct,12.5\r\n\
                    ,_result,0,1500,net.tx_mbps,3\r\n\r\n";
        let series = parse_agent(text).unwrap();
        assert_eq!(
            series[&Metric::Cpu],
            [Reading {
                time_ms: 1500,
                value: 12.5
            }]
        );
        assert_eq!(series[&Metric::NetTx][0].value, 3.0);
        assert!(parse_agent("\r\n").is_err());
    }

    #[test]
    fn computes_the_error_of_each_block() {
        // Errores de 10 % y 2 %.
        let reference = readings(0, [100.0; 20]);
        let agent = readings(0, [[110.0; 10], [98.0; 10]].concat());
        let result = compare(Metric::Cpu, &agent, &reference, 10).unwrap();
        assert_eq!((result.blocks, result.skipped), (2, 0));
        assert!((result.mean_error_pct - 6.0).abs() < 1e-9);
        assert!((result.max_error_pct - 10.0).abs() < 1e-9);
        assert!((result.agent_mean - 104.0).abs() < 1e-9);
        assert!(!result.meets_target());
    }

    #[test]
    fn a_phase_shift_is_not_a_measurement_error() {
        // La misma carga alterna leída con 600 ms de desfase.
        let load = || (0..121).map(|i| if i % 2 == 0 { 80.0 } else { 20.0 });
        let result = compare(
            Metric::Cpu,
            &readings(600, load()),
            &readings(0, load()),
            60,
        )
        .unwrap();
        assert!(result.mean_error_pct < 1.0, "{result:?}");
    }

    #[test]
    fn skips_blocks_without_enough_readings_or_reference() {
        let reference = readings(0, [[50.0; 10], [50.0; 10], [0.0; 10]].concat());
        let mut agent = readings(0, [50.0; 30]);
        // Al segundo bloque le faltan tres muestras.
        agent.retain(|reading| !(12_000..15_000).contains(&reading.time_ms));
        let result = compare(Metric::Cpu, &agent, &reference, 10).unwrap();
        assert_eq!((result.blocks, result.skipped), (1, 2));
        assert_eq!(result.mean_error_pct, 0.0);
    }

    #[test]
    fn rejects_series_that_do_not_overlap() {
        let agent = readings(0, [1.0; 60]);
        let reference = readings(500_000, [1.0; 60]);
        assert!(compare(Metric::Cpu, &agent, &reference, 60).is_err());
        assert!(compare(Metric::Cpu, &agent, &[], 60).is_err());
    }
}
