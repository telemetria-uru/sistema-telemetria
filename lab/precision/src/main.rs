//! Comparador de precisión: CSV con el error relativo de cada variable en un nodo.

use std::env;
use std::fs;
use std::path::Path;
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use lab_precision::{Metric, ReferenceFiles, compare, parse_agent, parse_reference};

const USAGE: &str =
    "usage: comparador-precision <node> <reference-dir> <agent.csv> [block-seconds]";

/// Duración de cada bloque si no se indica otra.
const DEFAULT_BLOCK_S: u32 = 60;

fn main() -> Result<ExitCode> {
    let args: Vec<String> = env::args().skip(1).collect();
    let (node, reference_dir, agent_file, block_s) = match args.as_slice() {
        [node, dir, agent] => (node, dir, agent, DEFAULT_BLOCK_S),
        [node, dir, agent, block] => (
            node,
            dir,
            agent,
            block.parse().context("invalid block-seconds")?,
        ),
        _ => bail!("{USAGE}"),
    };

    let read = |path: &Path| {
        fs::read_to_string(path).with_context(|| format!("cannot read {}", path.display()))
    };
    let dir = Path::new(reference_dir);
    let reference = parse_reference(&ReferenceFiles {
        cpu: &read(&dir.join("cpu.csv"))?,
        memory: &read(&dir.join("memory.csv"))?,
        net: &read(&dir.join("net.csv"))?,
        mem_total_kb: &read(&dir.join("mem_total_kb"))?,
    })?;
    let agent = parse_agent(&read(Path::new(agent_file))?)?;

    println!(
        "node,variable,metric,blocks,skipped,agent_mean,reference_mean,mean_error_pct,max_error_pct,meets_target"
    );
    let mut all_meet = true;
    for metric in Metric::ALL {
        let series =
            |source: &lab_precision::Series| source.get(&metric).cloned().unwrap_or_default();
        match compare(metric, &series(&agent), &series(&reference), block_s) {
            Ok(result) => {
                all_meet &= result.meets_target();
                println!(
                    "{node},{},{},{},{},{:.3},{:.3},{:.3},{:.3},{}",
                    metric.variable(),
                    metric.name(),
                    result.blocks,
                    result.skipped,
                    result.agent_mean,
                    result.reference_mean,
                    result.mean_error_pct,
                    result.max_error_pct,
                    result.meets_target(),
                );
            }
            // Una variable sin datos no impide obtener el resultado de las demás.
            Err(error) => {
                all_meet = false;
                eprintln!("{}: {error:#}", metric.name());
            }
        }
    }
    Ok(if all_meet {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}
