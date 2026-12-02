use std::sync::Arc;
use std::time::Duration;

use telemetry_proto::v1::MetricSample;
use tokio::time::{Instant, MissedTickBehavior, interval_at};

use crate::buffer::BatchBuffer;
use crate::now_ms;

const TICK: Duration = Duration::from_secs(1);

/// Planificador de muestreo: una muestra por segundo con un temporizador de periodo fijo.
pub struct Scheduler {
    buffer: Arc<BatchBuffer>,
}

impl Scheduler {
    pub fn new(buffer: Arc<BatchBuffer>) -> Self {
        Self { buffer }
    }

    pub async fn run(self) {
        // interval_at fija los instantes respecto al inicio: el tiempo de recolección no acumula deriva.
        let mut ticks = interval_at(Instant::now() + TICK, TICK);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            ticks.tick().await;
            self.buffer.push(self.build_sample());
        }
    }

    fn build_sample(&self) -> MetricSample {
        MetricSample {
            timestamp_ms: now_ms(),
            ..Default::default()
        }
    }
}
