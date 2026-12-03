use std::sync::Arc;
use std::time::Duration;

use telemetry_proto::v1::MetricSample;
use tokio::time::{Instant, MissedTickBehavior, interval_at};
use tracing::warn;

use crate::buffer::BatchBuffer;
use crate::collectors::Collector;
use crate::now_ms;

const TICK: Duration = Duration::from_secs(1);

/// Planificador de muestreo: una muestra por segundo con un temporizador de periodo fijo (Figura 4.10).
pub struct Scheduler {
    collectors: Vec<Scheduled>,
    buffer: Arc<BatchBuffer>,
}

struct Scheduled {
    collector: Box<dyn Collector>,
    /// Segundo, desde el inicio, en que le toca la próxima lectura.
    next_s: u64,
    failing: bool,
}

impl Scheduler {
    pub fn new(collectors: Vec<Box<dyn Collector>>, buffer: Arc<BatchBuffer>) -> Self {
        let collectors = collectors
            .into_iter()
            .map(|collector| Scheduled {
                collector,
                next_s: 0,
                failing: false,
            })
            .collect();
        Self { collectors, buffer }
    }

    pub async fn run(mut self) {
        // interval_at fija los instantes respecto al inicio: el tiempo de recolección no acumula deriva.
        // Si el nodo se suspende, los instantes perdidos se saltan en lugar de recuperarse en ráfaga.
        let first = Instant::now() + TICK;
        let mut ticks = interval_at(first, TICK);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let tick = ticks.tick().await;
            let sample = self.build_sample((tick - first).as_secs());
            self.buffer.push(sample);
        }
    }

    /// La primera muestra incluye todos los grupos; después, cada uno según su periodo.
    fn build_sample(&mut self, elapsed_s: u64) -> MetricSample {
        let mut sample = MetricSample {
            timestamp_ms: now_ms(),
            ..Default::default()
        };
        for scheduled in &mut self.collectors {
            if elapsed_s < scheduled.next_s {
                continue;
            }
            let period = scheduled.collector.period().as_secs();
            scheduled.next_s = (elapsed_s / period + 1) * period;
            let result = scheduled.collector.collect(&mut sample);
            // Solo se avisa cuando empieza a fallar, no en cada muestra.
            if let Err(error) = &result
                && !scheduled.failing
            {
                let collector = scheduled.collector.name();
                warn!(collector, error = format!("{error:#}"), "collector failed");
            }
            scheduled.failing = result.is_err();
        }
        sample
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use anyhow::{Result, bail};
    use telemetry_proto::v1::LoadAvg;

    use super::*;

    /// Registra en qué segundos se le invoca y, opcionalmente, tarda en responder.
    struct Probe {
        period_s: u64,
        start: Instant,
        calls: Arc<Mutex<Vec<u64>>>,
    }

    impl Collector for Probe {
        fn name(&self) -> &'static str {
            "probe"
        }

        fn period(&self) -> Duration {
            Duration::from_secs(self.period_s)
        }

        fn collect(&mut self, _: &mut MetricSample) -> Result<()> {
            let ms = self.start.elapsed().as_millis() as u64;
            self.calls.lock().unwrap().push(ms);
            Ok(())
        }
    }

    struct Broken;

    impl Collector for Broken {
        fn name(&self) -> &'static str {
            "broken"
        }

        fn period(&self) -> Duration {
            TICK
        }

        fn collect(&mut self, _: &mut MetricSample) -> Result<()> {
            bail!("no data")
        }
    }

    struct Load;

    impl Collector for Load {
        fn name(&self) -> &'static str {
            "load"
        }

        fn period(&self) -> Duration {
            TICK
        }

        fn collect(&mut self, sample: &mut MetricSample) -> Result<()> {
            sample.load = Some(LoadAvg::default());
            Ok(())
        }
    }

    fn buffer() -> Arc<BatchBuffer> {
        Arc::new(BatchBuffer::new("node-1".into(), 0, 1, 1000))
    }

    #[tokio::test(start_paused = true)]
    async fn each_collector_runs_at_its_period_without_drift() {
        let start = Instant::now();
        let probes: Vec<_> = [1, 5, 60]
            .map(|period_s| (period_s, Arc::new(Mutex::new(Vec::new()))))
            .into();
        let collectors = probes
            .iter()
            .map(|(period_s, calls)| {
                Box::new(Probe {
                    period_s: *period_s,
                    start,
                    calls: calls.clone(),
                }) as Box<dyn Collector>
            })
            .collect();
        let buffer = buffer();
        let run = Scheduler::new(collectors, buffer.clone()).run();
        let _ = tokio::time::timeout(Duration::from_millis(120_500), run).await;

        let calls = |i: usize| probes[i].1.lock().unwrap().clone();
        let every = |period: u64, count: u64| -> Vec<u64> {
            (0..count).map(|n| 1000 + n * period * 1000).collect()
        };
        assert_eq!(calls(0), every(1, 120));
        assert_eq!(calls(1), every(5, 24));
        assert_eq!(calls(2), every(60, 2));
        assert_eq!(buffer.pending(), 120);
    }

    #[test]
    fn a_skipped_second_does_not_lose_the_slow_groups() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let probe = Probe {
            period_s: 5,
            start: Instant::now(),
            calls: calls.clone(),
        };
        let mut scheduler = Scheduler::new(vec![Box::new(probe)], buffer());
        // El segundo 5 se perdió: la lectura se hace en el 6 y la siguiente vuelve a su sitio en el 10.
        let counts: Vec<usize> = [0, 4, 6, 7, 10, 11]
            .map(|second| {
                scheduler.build_sample(second);
                calls.lock().unwrap().len()
            })
            .into();
        assert_eq!(counts, [1, 1, 2, 2, 3, 3]);
    }

    #[test]
    fn a_failing_collector_does_not_affect_the_others() {
        let mut scheduler = Scheduler::new(vec![Box::new(Broken), Box::new(Load)], buffer());
        assert!(scheduler.build_sample(0).load.is_some());
        assert!(scheduler.build_sample(1).load.is_some());
    }
}
