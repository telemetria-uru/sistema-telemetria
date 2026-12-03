//! Binario CLI del observador externo de recursos del agente (sección 3.4, issue #38).

use std::env;
use std::fs::{self, File};
use std::io::{self, BufWriter};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use lab_observer::{ObserverConfig, find_pid_by_name, observe_process};
use tokio::signal::unix::{SignalKind, signal};

const USAGE: &str = "\
usage: observador-externo [OPTIONS]

Options:
  --pid <PID>                  Explicit PID of the process to observe
  --process-name <NAME>        Process name in /proc/<pid>/comm (default: agente-telemetria)
  --node-id <ID>               Node identifier in CSV rows (default: local-node)
  --server-port <PORT>         Remote server TCP port for network filter (default: 50051)
  --no-net                     Skip TCP socket inspection (CPU and RSS only)
  --interval-ms <MS>           Sampling period in milliseconds (default: 1000)
  --duration-s <SECONDS>       Optional observation window duration in seconds
  --output <PATH>              Output CSV file path (default: stdout)
  --version                    Print version and exit
  -h, --help                   Print help and exit";

struct CliArgs {
    pid: Option<u32>,
    process_name: String,
    node_id: String,
    server_port: Option<u16>,
    interval_ms: u64,
    duration_s: Option<u64>,
    output: Option<PathBuf>,
}

fn default_node_id() -> String {
    fs::read_to_string("/etc/hostname")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "local-node".to_owned())
}

fn parse_args<I: IntoIterator<Item = String>>(iter: I) -> Result<Option<CliArgs>> {
    let mut args = iter.into_iter();
    let mut parsed = CliArgs {
        pid: None,
        process_name: "agente-telemetria".to_owned(),
        node_id: default_node_id(),
        server_port: Some(50051),
        interval_ms: 1000,
        duration_s: None,
        output: None,
    };

    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--version" => {
                println!("observador-externo {}", env!("CARGO_PKG_VERSION"));
                return Ok(None);
            }
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(None);
            }
            "--pid" => {
                let raw = args.next().context("missing value for --pid")?;
                parsed.pid = Some(raw.parse().context("invalid --pid")?);
            }
            "--process-name" => {
                parsed.process_name = args.next().context("missing value for --process-name")?;
            }
            "--node-id" => {
                parsed.node_id = args.next().context("missing value for --node-id")?;
            }
            "--server-port" => {
                let raw = args.next().context("missing value for --server-port")?;
                parsed.server_port = Some(raw.parse().context("invalid --server-port")?);
            }
            "--no-net" => {
                parsed.server_port = None;
            }
            "--interval-ms" => {
                let raw = args.next().context("missing value for --interval-ms")?;
                parsed.interval_ms = raw.parse().context("invalid --interval-ms")?;
            }
            "--duration-s" => {
                let raw = args.next().context("missing value for --duration-s")?;
                parsed.duration_s = Some(raw.parse().context("invalid --duration-s")?);
            }
            "--output" => {
                let raw = args.next().context("missing value for --output")?;
                parsed.output = Some(PathBuf::from(raw));
            }
            unknown => bail!("unknown argument: {unknown}\n{USAGE}"),
        }
    }

    if parsed.interval_ms == 0 {
        bail!("--interval-ms must be greater than zero");
    }
    if parsed.duration_s == Some(0) {
        bail!("--duration-s must be greater than zero");
    }

    Ok(Some(parsed))
}

async fn shutdown_signal() -> Result<()> {
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
    }
    Ok(())
}

// Un solo hilo minimiza el impacto del observador sobre el nodo evaluado en Fase 4.
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let Some(cli) = parse_args(env::args().skip(1))? else {
        return Ok(());
    };

    let pid = match cli.pid {
        Some(pid) => pid,
        None => find_pid_by_name(&cli.process_name, Path::new("/proc"))?
            .with_context(|| format!("process '{}' not found in /proc", cli.process_name))?,
    };

    let config = ObserverConfig {
        pid,
        node_id: cli.node_id,
        interval: Duration::from_millis(cli.interval_ms),
        duration: cli.duration_s.map(Duration::from_secs),
        server_port: cli.server_port,
    };

    eprintln!(
        "starting external observer node_id={} pid={} interval_ms={}",
        config.node_id, config.pid, cli.interval_ms
    );

    let shutdown = async {
        let _ = shutdown_signal().await;
    };

    let samples = match cli.output {
        Some(path) => {
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent)?;
            }
            let file = File::create(&path)
                .with_context(|| format!("failed to create output file {}", path.display()))?;
            let mut writer = BufWriter::new(file);
            observe_process(&config, &mut writer, shutdown).await?
        }
        None => {
            let stdout = io::stdout();
            let mut writer = BufWriter::new(stdout.lock());
            observe_process(&config, &mut writer, shutdown).await?
        }
    };

    eprintln!("external observer stopped after {samples} samples");
    Ok(())
}
