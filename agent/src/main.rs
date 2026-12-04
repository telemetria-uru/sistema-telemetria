use std::path::Path;

use agent::Agent;
use agent::config::AgentConfig;
use anyhow::{Context, Result, bail};
use tokio::signal::unix::{SignalKind, signal};
use tracing::info;
use tracing_subscriber::filter::LevelFilter;

// Un solo hilo basta para el muestreo y el envío, y reduce la memoria del agente.
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let path = match args.as_slice() {
        [flag] if flag == "--version" => {
            println!("agente-telemetria {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        [path] if !path.starts_with('-') => Path::new(path),
        _ => bail!("usage: agente-telemetria <config.toml> | --version"),
    };

    // LOG_LEVEL: error, warn, info (por defecto), debug o trace.
    let level = match std::env::var("LOG_LEVEL") {
        Ok(level) => level.parse().context("invalid LOG_LEVEL")?,
        Err(_) => LevelFilter::INFO,
    };
    tracing_subscriber::fmt()
        .with_max_level(level)
        .with_writer(std::io::stderr)
        .init();

    let config = AgentConfig::from_file(path)?;
    info!(
        version = env!("CARGO_PKG_VERSION"),
        node_id = config.node_id,
        server = config.server_addr,
        "starting agent"
    );
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Agent::new(config)
        .run(async move {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = interrupt.recv() => {}
            }
        })
        .await
}
