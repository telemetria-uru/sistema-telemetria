//! Cola acotada con contrapresión entre `IngestService` y `Aggregator` (Figuras 4.6 y 4.12).

use std::fmt;
use std::time::Instant;

use telemetry_proto::v1::MetricBatch;
use tokio::sync::mpsc;

/// Capacidad por defecto de la cola acotada de lotes en memoria.
pub const DEFAULT_INGEST_QUEUE_CAPACITY: usize = 256;

/// Error devuelto al intentar encolar un lote cuando el consumidor ya cerró la cola.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueClosedError;

impl fmt::Display for QueueClosedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ingest queue consumer has been closed")
    }
}

impl std::error::Error for QueueClosedError {}

/// Sobre de transporte interno que acompaña a cada `MetricBatch` recibido.
#[derive(Debug, Clone)]
pub struct BatchEnvelope {
    pub batch: MetricBatch,
    pub received_at: Instant,
}

impl BatchEnvelope {
    /// Envuelve un lote recién recibido con su instante local de llegada.
    #[must_use]
    pub fn new(batch: MetricBatch) -> Self {
        Self {
            batch,
            received_at: Instant::now(),
        }
    }
}

/// Extremo productor de la cola acotada de ingesta.
#[derive(Debug, Clone)]
pub struct IngestQueue {
    tx: mpsc::Sender<BatchEnvelope>,
    capacity: usize,
}

/// Extremo consumidor de la cola acotada de ingesta (consumido por `Aggregator`).
#[derive(Debug)]
pub struct IngestQueueReceiver {
    rx: mpsc::Receiver<BatchEnvelope>,
}

impl IngestQueue {
    /// Crea un par productor/consumidor con capacidad acotada (mínimo 1).
    #[must_use]
    pub fn new(capacity: usize) -> (Self, IngestQueueReceiver) {
        let bounded = capacity.max(1);
        let (tx, rx) = mpsc::channel(bounded);
        (
            Self {
                tx,
                capacity: bounded,
            },
            IngestQueueReceiver { rx },
        )
    }

    /// Encola un lote esperando espacio si la cola está llena (aplica contrapresión al flujo gRPC).
    pub async fn send(&self, envelope: BatchEnvelope) -> Result<(), QueueClosedError> {
        self.tx.send(envelope).await.map_err(|_| QueueClosedError)
    }

    /// Capacidad máxima configurada para la cola.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Indica si el consumidor cerró el extremo de lectura.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }
}

impl IngestQueueReceiver {
    /// Recibe el siguiente lote en orden FIFO, o `None` si todos los productores cerraron.
    pub async fn recv(&mut self) -> Option<BatchEnvelope> {
        self.rx.recv().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::timeout;

    fn sample_batch(seq: u64) -> MetricBatch {
        MetricBatch {
            node_id: "node-1".into(),
            batch_seq: seq,
            agent_start_ms: 1_700_000_000_000,
            samples: Vec::new(),
        }
    }

    #[tokio::test]
    async fn preserves_fifo_order() {
        let (queue, mut rx) = IngestQueue::new(4);

        queue
            .send(BatchEnvelope::new(sample_batch(1)))
            .await
            .unwrap();
        queue
            .send(BatchEnvelope::new(sample_batch(2)))
            .await
            .unwrap();
        drop(queue);

        let first = rx.recv().await.unwrap();
        let second = rx.recv().await.unwrap();
        assert_eq!(first.batch.batch_seq, 1);
        assert_eq!(second.batch.batch_seq, 2);
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn applies_backpressure_when_full_until_consumer_drains() {
        let (queue, mut rx) = IngestQueue::new(1);

        // Primer lote entra inmediatamente en la cola de capacidad 1.
        queue
            .send(BatchEnvelope::new(sample_batch(1)))
            .await
            .unwrap();

        // El segundo envío debe quedar suspendido mientras la cola siga llena.
        let producer = queue.clone();
        let mut second_send =
            tokio::spawn(async move { producer.send(BatchEnvelope::new(sample_batch(2))).await });

        assert!(
            timeout(Duration::from_millis(50), &mut second_send)
                .await
                .is_err(),
            "send should block while queue is at capacity"
        );

        // Al liberar un espacio, el segundo envío se desbloquea de inmediato.
        let first = rx.recv().await.unwrap();
        assert_eq!(first.batch.batch_seq, 1);

        let send_result = timeout(Duration::from_secs(1), second_send)
            .await
            .expect("second send should unblock after recv")
            .unwrap();
        assert!(send_result.is_ok());

        let second = rx.recv().await.unwrap();
        assert_eq!(second.batch.batch_seq, 2);
    }

    #[tokio::test]
    async fn returns_closed_error_when_receiver_is_dropped() {
        let (queue, rx) = IngestQueue::new(2);
        drop(rx);

        assert!(queue.is_closed());
        let err = queue
            .send(BatchEnvelope::new(sample_batch(1)))
            .await
            .unwrap_err();
        assert_eq!(err, QueueClosedError);
    }
}
