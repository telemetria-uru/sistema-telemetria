//! Difusión en vivo de muestras y eventos de estado hacia `api-consulta` (Figura 4.6, issue #26).

use telemetry_proto::v1::LiveUpdate;
use tokio::sync::broadcast;

/// Capacidad por defecto del canal de difusión en vivo.
pub const DEFAULT_LIVE_CHANNEL_CAPACITY: usize = 256;

/// Difusor en memoria basado en `tokio::sync::broadcast` para `LiveUpdate`.
#[derive(Debug, Clone)]
pub struct LiveBroadcaster {
    tx: broadcast::Sender<LiveUpdate>,
}

impl Default for LiveBroadcaster {
    fn default() -> Self {
        Self::new(DEFAULT_LIVE_CHANNEL_CAPACITY)
    }
}

impl LiveBroadcaster {
    /// Crea un difusor con capacidad acotada (mínimo 1).
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let (tx, _rx) = broadcast::channel(capacity.max(1));
        Self { tx }
    }

    /// Publica una actualización en vivo; devuelve cuántos suscriptores activos la recibieron.
    pub fn publish(&self, update: LiveUpdate) -> usize {
        self.tx.send(update).unwrap_or(0)
    }

    /// Crea una nueva suscripción independiente al flujo de actualizaciones.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<LiveUpdate> {
        self.tx.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::broadcast::error::RecvError;

    fn sample_update(node_id: &str, ts: i64) -> LiveUpdate {
        LiveUpdate {
            node_id: node_id.into(),
            timestamp_ms: ts,
            update: None,
        }
    }

    #[tokio::test]
    async fn fans_out_updates_to_multiple_subscribers() {
        let broadcaster = LiveBroadcaster::new(8);
        assert_eq!(broadcaster.publish(sample_update("node-0", 1)), 0);

        let mut rx1 = broadcaster.subscribe();
        let mut rx2 = broadcaster.subscribe();

        assert_eq!(broadcaster.publish(sample_update("node-1", 100)), 2);

        assert_eq!(rx1.recv().await.unwrap().node_id, "node-1");
        assert_eq!(rx2.recv().await.unwrap().node_id, "node-1");
    }

    #[tokio::test]
    async fn slow_subscriber_reports_lag_and_continues_receiving() {
        let broadcaster = LiveBroadcaster::new(2);
        let mut rx = broadcaster.subscribe();

        broadcaster.publish(sample_update("node-1", 1));
        broadcaster.publish(sample_update("node-1", 2));
        broadcaster.publish(sample_update("node-1", 3));

        assert!(matches!(rx.recv().await, Err(RecvError::Lagged(1))));
        assert_eq!(rx.recv().await.unwrap().timestamp_ms, 2);
        assert_eq!(rx.recv().await.unwrap().timestamp_ms, 3);
    }
}
