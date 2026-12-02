use std::path::Path;

use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use tonic::transport::Uri;

/// Configuración del agente, leída de un archivo TOML (ver `agent.example.toml`).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentConfig {
    pub node_id: String,
    pub server_addr: String,
    pub iface: String,
    #[serde(default)]
    pub service_ports: Vec<u16>,
    #[serde(default)]
    pub mounts: Vec<String>,
    #[serde(default = "default_batch_interval_s")]
    pub batch_interval_s: usize,
    #[serde(default = "default_buffer_capacity")]
    pub buffer_capacity: usize,
}

fn default_batch_interval_s() -> usize {
    5
}

fn default_buffer_capacity() -> usize {
    720
}

impl AgentConfig {
    pub fn from_file(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read config file {}", path.display()))?;
        Self::parse(&text).with_context(|| format!("invalid config file {}", path.display()))
    }

    pub fn parse(text: &str) -> Result<Self> {
        let config: Self = toml::from_str(text)?;
        config.validate()?;
        Ok(config)
    }

    /// Dirección del servidor ya validada: host y puerto.
    pub fn server_host_port(&self) -> Result<(String, u16)> {
        let uri: Uri = self
            .server_addr
            .parse()
            .context("server_addr is not a valid URI")?;
        ensure!(
            uri.scheme_str() == Some("http"),
            "server_addr must start with http:// (the telemetry channel has no TLS)"
        );
        let host = uri.host().context("server_addr has no host")?;
        let port = uri.port_u16().context("server_addr has no port")?;
        // Las direcciones IPv6 van entre corchetes en la URI, pero no al conectar.
        let host = host.trim_start_matches('[').trim_end_matches(']');
        Ok((host.to_owned(), port))
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            (1..=64).contains(&self.node_id.len())
                && self
                    .node_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)),
            "node_id must have 1 to 64 letters, digits, '.', '_' or '-'"
        );
        self.server_host_port()?;
        // IFNAMSIZ del núcleo: 16 bytes con el terminador.
        ensure!(
            (1..=15).contains(&self.iface.len()),
            "iface must have 1 to 15 characters"
        );
        ensure!(
            !self.service_ports.contains(&0),
            "service_ports cannot contain 0"
        );
        ensure!(
            self.service_ports.len() <= 32,
            "service_ports accepts up to 32 ports"
        );
        ensure!(
            (1..=10).contains(&self.batch_interval_s),
            "batch_interval_s must be between 1 and 10"
        );
        ensure!(
            (1..=10_000).contains(&self.buffer_capacity),
            "buffer_capacity must be between 1 and 10000"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINIMAL: &str = r#"
        node_id = "node-1"
        server_addr = "http://10.0.0.1:50051"
        iface = "eth0"
    "#;

    #[test]
    fn example_file_is_valid() {
        let config = AgentConfig::parse(include_str!("../agent.example.toml")).unwrap();
        assert_eq!(config.batch_interval_s, 5);
        assert_eq!(config.buffer_capacity, 720);
    }

    #[test]
    fn optional_fields_take_the_design_defaults() {
        let config = AgentConfig::parse(MINIMAL).unwrap();
        assert_eq!(config.batch_interval_s, 5);
        assert_eq!(config.buffer_capacity, 720);
        assert!(config.service_ports.is_empty() && config.mounts.is_empty());
        assert_eq!(
            config.server_host_port().unwrap(),
            ("10.0.0.1".into(), 50051)
        );
    }

    #[test]
    fn ipv6_server_address_loses_its_brackets() {
        let config = AgentConfig::parse(&MINIMAL.replace("10.0.0.1", "[fd00::1]")).unwrap();
        assert_eq!(
            config.server_host_port().unwrap(),
            ("fd00::1".into(), 50051)
        );
    }

    #[test]
    fn invalid_values_are_rejected() {
        for (from, to) in [
            ("node-1", ""),
            ("node-1", "node 1"),
            ("http://", "https://"),
            (":50051", ""),
            ("eth0", "an-interface-name-too-long"),
        ] {
            assert!(
                AgentConfig::parse(&MINIMAL.replace(from, to)).is_err(),
                "{from} -> {to}"
            );
        }
        for line in [
            "batch_interval_s = 0",
            "batch_interval_s = 11",
            "buffer_capacity = 0",
            "service_ports = [0]",
            "service_ports = [70000]",
            "unknown_field = 1",
        ] {
            assert!(
                AgentConfig::parse(&format!("{MINIMAL}\n{line}")).is_err(),
                "{line}"
            );
        }
    }
}
