use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};

use telemetry_proto::v1::{MetricBatch, MetricSample};
use tokio::sync::Notify;
use tracing::{info, warn};

/// Búfer circular de lotes: los conserva hasta recibir su acuse y, si se llena, descarta el más antiguo.
pub struct BatchBuffer {
    node_id: String,
    agent_start_ms: i64,
    samples_per_batch: usize,
    capacity: usize,
    state: Mutex<State>,
    changed: Notify,
    emptied: Notify,
}

struct State {
    /// Lotes sin acuse, en orden de `batch_seq`.
    pending: VecDeque<MetricBatch>,
    /// Cuántos de los primeros `pending` ya se enviaron por la conexión actual.
    sent: usize,
    current: Vec<MetricSample>,
    next_seq: u64,
    /// Lotes descartados desde el último acuse.
    dropped: u64,
}

impl BatchBuffer {
    pub fn new(
        node_id: String,
        agent_start_ms: i64,
        samples_per_batch: usize,
        capacity: usize,
    ) -> Self {
        Self {
            node_id,
            agent_start_ms,
            samples_per_batch,
            capacity,
            state: Mutex::new(State {
                pending: VecDeque::new(),
                sent: 0,
                current: Vec::with_capacity(samples_per_batch),
                next_seq: 1,
                dropped: 0,
            }),
            changed: Notify::new(),
            emptied: Notify::new(),
        }
    }

    /// Añade una muestra y cierra el lote cuando reúne las del intervalo.
    pub fn push(&self, sample: MetricSample) {
        let mut state = self.lock();
        state.current.push(sample);
        if state.current.len() >= self.samples_per_batch {
            self.close_batch(&mut state);
        }
    }

    /// Cierra el lote en curso aunque esté incompleto (al detener el agente).
    pub fn flush(&self) {
        let mut state = self.lock();
        if !state.current.is_empty() {
            self.close_batch(&mut state);
        }
    }

    /// Siguiente lote sin enviar por la conexión actual. Permanece en el búfer hasta su acuse.
    pub fn take_batch(&self) -> Option<MetricBatch> {
        let mut state = self.lock();
        let batch = state.pending.get(state.sent)?.clone();
        state.sent += 1;
        Some(batch)
    }

    /// Como `take_batch`, pero espera a que haya un lote.
    pub async fn next_batch(&self) -> MetricBatch {
        loop {
            if let Some(batch) = self.take_batch() {
                return batch;
            }
            self.changed.notified().await;
        }
    }

    /// Libera los lotes enviados hasta `seq` inclusive: el servidor responde en el orden de envío.
    pub fn ack(&self, seq: u64) {
        let mut state = self.lock();
        while state.sent > 0 && state.pending.front().is_some_and(|b| b.batch_seq <= seq) {
            state.pending.pop_front();
            state.sent -= 1;
        }
        if state.dropped > 0 {
            info!(dropped = state.dropped, "server is acknowledging again");
            state.dropped = 0;
        }
        if state.pending.is_empty() {
            self.emptied.notify_waiters();
        }
    }

    /// Tras reconectar, los lotes sin acuse se envían de nuevo, en orden y antes de los nuevos.
    pub fn rewind(&self) {
        self.lock().sent = 0;
        self.changed.notify_one();
    }

    /// Espera a que todos los lotes tengan su acuse.
    pub async fn wait_empty(&self) {
        loop {
            let emptied = self.emptied.notified();
            if self.lock().pending.is_empty() {
                return;
            }
            emptied.await;
        }
    }

    pub fn pending(&self) -> usize {
        self.lock().pending.len()
    }

    fn close_batch(&self, state: &mut State) {
        if state.pending.len() >= self.capacity {
            Self::drop_oldest(state);
        }
        let samples = std::mem::replace(
            &mut state.current,
            Vec::with_capacity(self.samples_per_batch),
        );
        let batch_seq = state.next_seq;
        state.next_seq += 1;
        state.pending.push_back(MetricBatch {
            node_id: self.node_id.clone(),
            batch_seq,
            agent_start_ms: self.agent_start_ms,
            samples,
        });
        self.changed.notify_one();
    }

    fn drop_oldest(state: &mut State) {
        if state.pending.pop_front().is_some() {
            state.sent = state.sent.saturating_sub(1);
            state.dropped += 1;
            // Solo el primero: sin servidor se descarta un lote por intervalo.
            if state.dropped == 1 {
                warn!("retry buffer is full, dropping the oldest batches");
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("buffer lock poisoned")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn buffer(samples_per_batch: usize, capacity: usize) -> BatchBuffer {
        BatchBuffer::new("node-1".into(), 42, samples_per_batch, capacity)
    }

    fn push(buffer: &BatchBuffer, timestamps: std::ops::Range<i64>) {
        for timestamp_ms in timestamps {
            buffer.push(MetricSample {
                timestamp_ms,
                ..Default::default()
            });
        }
    }

    fn taken(buffer: &BatchBuffer) -> Vec<u64> {
        std::iter::from_fn(|| buffer.take_batch())
            .map(|b| b.batch_seq)
            .collect()
    }

    #[test]
    fn groups_samples_in_batches_with_increasing_seq() {
        let buffer = buffer(5, 720);
        push(&buffer, 0..4);
        assert!(buffer.take_batch().is_none());
        push(&buffer, 4..10);

        let first = buffer.take_batch().unwrap();
        assert_eq!(
            (first.batch_seq, first.agent_start_ms, first.samples.len()),
            (1, 42, 5)
        );
        assert_eq!(first.samples[4].timestamp_ms, 4);
        assert_eq!(buffer.take_batch().unwrap().batch_seq, 2);
        assert!(buffer.take_batch().is_none());
    }

    #[test]
    fn batches_stay_until_acknowledged_and_are_resent_in_order() {
        let buffer = buffer(1, 720);
        push(&buffer, 0..3);
        assert_eq!(taken(&buffer), [1, 2, 3]);
        buffer.ack(1);
        assert_eq!(buffer.pending(), 2);

        buffer.rewind();
        push(&buffer, 3..4);
        assert_eq!(taken(&buffer), [2, 3, 4]);
        buffer.ack(4);
        assert_eq!(buffer.pending(), 0);
    }

    #[test]
    fn ack_never_releases_batches_that_were_not_sent() {
        let buffer = buffer(1, 720);
        push(&buffer, 0..3);
        buffer.take_batch();
        buffer.ack(99);
        assert_eq!(taken(&buffer), [2, 3]);
    }

    #[test]
    fn drops_the_oldest_when_full() {
        let buffer = buffer(1, 3);
        push(&buffer, 0..2);
        assert_eq!(taken(&buffer), [1, 2]);
        push(&buffer, 2..5);
        // Se descartaron 1 y 2, ya enviados: quedan 3, 4 y 5 por enviar.
        assert_eq!(buffer.pending(), 3);
        assert_eq!(taken(&buffer), [3, 4, 5]);
        // Un acuse tardío de un lote descartado no afecta a los demás.
        buffer.ack(1);
        assert_eq!(buffer.pending(), 3);
    }

    #[test]
    fn flush_closes_an_incomplete_batch_once() {
        let buffer = buffer(5, 720);
        buffer.flush();
        assert_eq!(buffer.pending(), 0);
        push(&buffer, 0..2);
        buffer.flush();
        buffer.flush();
        assert_eq!(buffer.take_batch().unwrap().samples.len(), 2);
        assert_eq!(buffer.pending(), 1);
    }

    #[tokio::test]
    async fn waits_for_new_batches_and_for_the_last_ack() {
        let buffer = buffer(1, 720);
        let (batch, ()) = tokio::join!(buffer.next_batch(), async { push(&buffer, 0..1) });
        assert_eq!(batch.batch_seq, 1);
        tokio::join!(buffer.wait_empty(), async {
            tokio::task::yield_now().await;
            buffer.ack(1);
        });
        assert_eq!(buffer.pending(), 0);
    }
}
