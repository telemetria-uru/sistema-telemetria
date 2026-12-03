use std::time::Duration;

use anyhow::{Context, Result};
use telemetry_proto::v1::{LoadAvg, MetricSample};

use super::{Collector, read};

/// Variable 2: carga promedio en ventanas de 1, 5 y 15 min.
pub struct LoadCollector;

impl Collector for LoadCollector {
    fn name(&self) -> &'static str {
        "load"
    }

    fn period(&self) -> Duration {
        Duration::from_secs(5)
    }

    fn collect(&mut self, sample: &mut MetricSample) -> Result<()> {
        sample.load = Some(parse(&read("/proc/loadavg")?)?);
        Ok(())
    }
}

fn parse(text: &str) -> Result<LoadAvg> {
    let mut fields = text.split_ascii_whitespace().map(str::parse::<f32>);
    let mut next = || {
        fields
            .next()
            .context("incomplete load average")?
            .context("invalid load average")
    };
    Ok(LoadAvg {
        load1: next()?,
        load5: next()?,
        load15: next()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_three_windows() {
        let load = parse("0.52 1.04 12.50 3/612 98765\n").unwrap();
        assert_eq!((load.load1, load.load5, load.load15), (0.52, 1.04, 12.5));
        assert!(parse("0.52 1.04").is_err());
        assert!(parse("a b c").is_err());
    }
}
