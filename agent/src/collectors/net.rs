use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use telemetry_proto::v1::{MetricSample, NetIfaceStats};

use super::{Collector, read};

const PATH: &str = "/proc/net/dev";

/// Variable 8: bytes recibidos y enviados por interfaz en el intervalo.
pub struct NetCollector {
    /// Interfaz de la LAN según la configuración: siempre se mide.
    iface: String,
    prev: HashMap<String, Counters>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Counters {
    rx: u64,
    tx: u64,
}

impl NetCollector {
    pub fn new(iface: &str) -> Result<Self> {
        let prev = parse(&read(PATH)?)?;
        ensure!(
            prev.contains_key(iface),
            "network interface {iface} does not exist"
        );
        Ok(Self {
            iface: iface.to_owned(),
            prev,
        })
    }

    /// Además de la configurada se miden las interfaces físicas; no los puentes ni las de contenedores.
    fn is_measured(&self, iface: &str) -> bool {
        iface == self.iface
            || Path::new("/sys/class/net")
                .join(iface)
                .join("device")
                .exists()
    }
}

impl Collector for NetCollector {
    fn name(&self) -> &'static str {
        "net"
    }

    fn period(&self) -> Duration {
        Duration::from_secs(1)
    }

    fn collect(&mut self, sample: &mut MetricSample) -> Result<()> {
        let now = parse(&read(PATH)?)?;
        sample.net = deltas(&self.prev, &now, |iface| self.is_measured(iface));
        self.prev = now;
        Ok(())
    }
}

/// Las interfaces nuevas se omiten hasta la segunda lectura.
fn deltas(
    prev: &HashMap<String, Counters>,
    now: &HashMap<String, Counters>,
    is_measured: impl Fn(&str) -> bool,
) -> Vec<NetIfaceStats> {
    // Si el contador retrocede, la interfaz se recreó y su valor actual es lo transferido desde entonces.
    let delta = |now: u64, prev: u64| now.checked_sub(prev).unwrap_or(now);
    let mut stats: Vec<_> = now
        .iter()
        .filter(|(iface, _)| is_measured(iface))
        .filter_map(|(iface, now)| {
            let prev = prev.get(iface)?;
            Some(NetIfaceStats {
                iface: iface.clone(),
                rx_bytes: delta(now.rx, prev.rx),
                tx_bytes: delta(now.tx, prev.tx),
            })
        })
        .collect();
    stats.sort_by(|a, b| a.iface.cmp(&b.iface));
    stats
}

fn parse(dev: &str) -> Result<HashMap<String, Counters>> {
    // Dos líneas de encabezado; después "iface: rx_bytes … (8 campos) tx_bytes …".
    dev.lines()
        .skip(2)
        .map(|line| {
            let (iface, counters) = line
                .rsplit_once(':')
                .context("invalid line in /proc/net/dev")?;
            let mut fields = counters.split_ascii_whitespace();
            let mut field = |n| -> Result<u64> {
                let value = fields.nth(n).context("incomplete line in /proc/net/dev")?;
                value.parse().context("invalid counter in /proc/net/dev")
            };
            let counters = Counters {
                rx: field(0)?,
                tx: field(7)?,
            };
            Ok((iface.trim().to_owned(), counters))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEADER: &str = "\
Inter-|   Receive                                                |  Transmit
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
";

    fn table(rows: &str) -> HashMap<String, Counters> {
        parse(&format!("{HEADER}{rows}")).unwrap()
    }

    #[test]
    fn reports_the_bytes_of_the_interval() {
        let before = table(
            "    lo: 500 1 0 0 0 0 0 0 500 1 0 0 0 0 0 0\n  eth0:1000 9 0 0 0 0 0 0 2000 9 0 0 0 0 0 0\n",
        );
        let after = table(
            "    lo: 900 1 0 0 0 0 0 0 900 1 0 0 0 0 0 0\n  eth0:1500 9 0 0 0 0 0 0 2700 9 0 0 0 0 0 0\n  eth1: 7 1 0 0 0 0 0 0 7 1 0 0 0 0 0 0\n",
        );
        let stats = deltas(&before, &after, |iface| iface != "lo");
        assert_eq!(stats.len(), 1);
        assert_eq!(
            (
                stats[0].iface.as_str(),
                stats[0].rx_bytes,
                stats[0].tx_bytes
            ),
            ("eth0", 500, 700)
        );
    }

    #[test]
    fn a_recreated_interface_does_not_underflow() {
        let before = table("eth0: 1000 0 0 0 0 0 0 0 1000 0 0 0 0 0 0 0\n");
        let after = table("eth0: 30 0 0 0 0 0 0 0 40 0 0 0 0 0 0 0\n");
        let stats = deltas(&before, &after, |_| true);
        assert_eq!((stats[0].rx_bytes, stats[0].tx_bytes), (30, 40));
    }

    #[test]
    fn malformed_input_is_an_error() {
        assert!(parse(&format!("{HEADER}eth0 1 2 3\n")).is_err());
        assert!(parse(&format!("{HEADER}eth0: 1 2 3\n")).is_err());
    }
}
