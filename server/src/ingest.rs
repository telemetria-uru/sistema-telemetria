//! Servicio gRPC de ingesta y difusión en vivo (Figuras 4.6, 4.8 y 4.12).

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use telemetry_proto::v1::live_feed_service_server::{LiveFeedService, LiveFeedServiceServer};
use telemetry_proto::v1::telemetry_service_server::{TelemetryService, TelemetryServiceServer};
use telemetry_proto::v1::{
    BatchAck, HeartbeatRequest, HeartbeatResponse, LiveRequest, LiveUpdate, MetricBatch,
};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, info, warn};

use crate::heartbeat::HeartbeatMonitor;
use crate::live::LiveBroadcaster;
use crate::queue::{BatchEnvelope, IngestQueue};
use crate::registry::NodeRegistry;

/// Capacidad del canal de acuses por flujo activo de un agente.
const ACK_CHANNEL_CAPACITY: usize = 64;
/// Capacidad del canal saliente por suscriptor interno de `LiveFeedService`.
const LIVE_STREAM_CAPACITY: usize = 64;

/// Implementación de `TelemetryService` y `LiveFeedService` en `ingesta-grpc` (Figura 4.6).
#[derive(Debug, Clone)]
pub struct IngestService {
    queue: IngestQueue,
    registry: Arc<NodeRegistry>,
    monitor: Option<HeartbeatMonitor>,
    live: LiveBroadcaster,
}

impl IngestService {
    /// Crea una nueva instancia conectada a `queue`, `registry`, `monitor` y `live`.
    #[must_use]
    pub fn new(
        queue: IngestQueue,
        registry: Arc<NodeRegistry>,
        monitor: Option<HeartbeatMonitor>,
        live: LiveBroadcaster,
    ) -> Self {
        Self {
            queue,
            registry,
            monitor,
            live,
        }
    }

    /// Envuelve el servicio en el servidor gRPC `TelemetryServiceServer`.
    #[must_use]
    pub fn into_server(self) -> TelemetryServiceServer<Self> {
        TelemetryServiceServer::new(self)
    }

    /// Envuelve el servicio en el servidor gRPC interno `LiveFeedServiceServer`.
    #[must_use]
    pub fn into_live_feed_server(self) -> LiveFeedServiceServer<Self> {
        LiveFeedServiceServer::new(self)
    }
}

/// Devuelve la marca de tiempo actual en milisegundos desde la época Unix.
fn current_unix_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
        })
}

/// Devuelve `true` si el identificador de nodo es no vacío y no contiene caracteres de control.
pub fn is_valid_node_id(node_id: &str) -> bool {
    let trimmed = node_id.trim();
    !trimmed.is_empty() && !node_id.chars().any(char::is_control)
}

#[tonic::async_trait]
impl TelemetryService for IngestService {
    type StreamMetricsStream = ReceiverStream<Result<BatchAck, Status>>;

    async fn stream_metrics(
        &self,
        request: Request<Streaming<MetricBatch>>,
    ) -> Result<Response<Self::StreamMetricsStream>, Status> {
        let mut inbound = request.into_inner();
        let queue = self.queue.clone();
        let registry = Arc::clone(&self.registry);
        let (tx, rx) = mpsc::channel(ACK_CHANNEL_CAPACITY);

        tokio::spawn(async move {
            info!("metrics stream opened");

            while let Some(item) = inbound.next().await {
                match item {
                    Ok(batch) => {
                        if !is_valid_node_id(&batch.node_id) {
                            warn!(
                                batch_seq = batch.batch_seq,
                                "dropping metric batch with invalid node_id"
                            );
                            continue;
                        }
                        let batch_seq = batch.batch_seq;
                        let node_id = batch.node_id.clone();
                        let agent_start_ms = batch.agent_start_ms;
                        let samples = batch.samples.len();

                        registry.touch(&node_id, batch_seq);

                        // Si la cola está llena, este await detiene la lectura del flujo (contrapresión HTTP/2).
                        if queue.send(BatchEnvelope::new(batch)).await.is_err() {
                            warn!(%node_id, batch_seq, "ingest queue closed, terminating stream");
                            let _ = tx
                                .send(Err(Status::unavailable("ingest queue closed")))
                                .await;
                            break;
                        }

                        info!(
                            %node_id,
                            batch_seq,
                            agent_start_ms,
                            samples,
                            "metric batch enqueued"
                        );

                        // El acuse se responde al encolar, sin esperar procesamiento ni InfluxDB.
                        if tx.send(Ok(BatchAck { batch_seq })).await.is_err() {
                            debug!(batch_seq, "client closed ack stream before receiving ack");
                            break;
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, "metrics stream error");
                        break;
                    }
                }
            }

            info!("metrics stream closed");
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let hb = request.into_inner();
        if !is_valid_node_id(&hb.node_id) {
            return Err(Status::invalid_argument(
                "node_id must not be empty or contain control characters",
            ));
        }
        let server_time_ms = current_unix_time_ms();

        info!(
            node_id = %hb.node_id,
            agent_version = %hb.agent_version,
            timestamp_ms = hb.timestamp_ms,
            "heartbeat received"
        );

        if let Some(monitor) = &self.monitor {
            monitor
                .reset(hb.node_id, hb.agent_version, server_time_ms)
                .await;
        } else {
            self.registry
                .record_heartbeat(&hb.node_id, &hb.agent_version, server_time_ms);
        }

        Ok(Response::new(HeartbeatResponse { server_time_ms }))
    }
}

#[tonic::async_trait]
impl LiveFeedService for IngestService {
    type SubscribeLiveStream = ReceiverStream<Result<LiveUpdate, Status>>;

    async fn subscribe_live(
        &self,
        request: Request<LiveRequest>,
    ) -> Result<Response<Self::SubscribeLiveStream>, Status> {
        let filter_node_id = request.into_inner().node_id;
        let mut live_rx = self.live.subscribe();
        let (tx, rx) = mpsc::channel(LIVE_STREAM_CAPACITY);

        tokio::spawn(async move {
            info!(
                filter = if filter_node_id.is_empty() {
                    "*"
                } else {
                    filter_node_id.as_str()
                },
                "live feed subscriber connected"
            );

            loop {
                match live_rx.recv().await {
                    Ok(update) => {
                        if !filter_node_id.is_empty() && update.node_id != filter_node_id {
                            continue;
                        }
                        if tx.send(Ok(update)).await.is_err() {
                            break;
                        }
                    }
                    Err(RecvError::Lagged(skipped)) => {
                        warn!(skipped, "live feed subscriber lagged behind broadcast");
                    }
                    Err(RecvError::Closed) => break,
                }
            }

            info!("live feed subscriber disconnected");
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queue::IngestQueueReceiver;
    use std::net::SocketAddr;
    use std::time::Duration;
    use telemetry_proto::v1::MetricSample;
    use telemetry_proto::v1::live_feed_service_client::LiveFeedServiceClient;
    use telemetry_proto::v1::telemetry_service_client::TelemetryServiceClient;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio::time::{sleep, timeout};
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Server;

    // Levanta un servidor gRPC efímero en localhost con TelemetryService y LiveFeedService.
    async fn spawn_test_server(
        queue_capacity: usize,
    ) -> (
        SocketAddr,
        IngestQueueReceiver,
        LiveBroadcaster,
        oneshot::Sender<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = TcpListenerStream::new(listener);
        let (queue, receiver) = IngestQueue::new(queue_capacity);
        let registry = Arc::new(NodeRegistry::new());
        let live = LiveBroadcaster::default();
        let service = IngestService::new(queue, registry, None, live.clone());
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        tokio::spawn(async move {
            Server::builder()
                .add_service(service.clone().into_server())
                .add_service(service.into_live_feed_server())
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = shutdown_rx.await;
                })
                .await
                .unwrap();
        });

        (addr, receiver, live, shutdown_tx)
    }

    #[tokio::test]
    async fn stream_metrics_enqueues_and_acknowledges_each_batch_in_order() {
        let (addr, mut queue_rx, _live, shutdown_tx) = spawn_test_server(8).await;
        let endpoint = format!("http://{addr}");
        let mut client = TelemetryServiceClient::connect(endpoint).await.unwrap();

        let batches = vec![
            MetricBatch {
                node_id: "node-1".into(),
                batch_seq: 1,
                agent_start_ms: 1_700_000_000_000,
                samples: vec![MetricSample::default()],
            },
            MetricBatch {
                node_id: "node-1".into(),
                batch_seq: 2,
                agent_start_ms: 1_700_000_000_000,
                samples: vec![MetricSample::default(), MetricSample::default()],
            },
            MetricBatch {
                node_id: "node-1".into(),
                batch_seq: 3,
                agent_start_ms: 1_700_000_000_000,
                samples: vec![],
            },
        ];

        let mut ack_stream = client
            .stream_metrics(tokio_stream::iter(batches))
            .await
            .unwrap()
            .into_inner();

        let mut acked_seqs = Vec::new();
        while let Some(ack) = ack_stream.next().await {
            acked_seqs.push(ack.unwrap().batch_seq);
        }

        assert_eq!(acked_seqs, vec![1, 2, 3]);
        assert_eq!(queue_rx.recv().await.unwrap().batch.batch_seq, 1);
        assert_eq!(queue_rx.recv().await.unwrap().batch.batch_seq, 2);
        assert_eq!(queue_rx.recv().await.unwrap().batch.batch_seq, 3);
        let _ = shutdown_tx.send(());
    }

    #[tokio::test]
    async fn stream_metrics_drops_invalid_batch_with_empty_node_id() {
        let (addr, mut queue_rx, _live, shutdown_tx) = spawn_test_server(4).await;
        let endpoint = format!("http://{addr}");
        let mut client = TelemetryServiceClient::connect(endpoint).await.unwrap();

        let batches = vec![
            MetricBatch {
                node_id: "   ".into(),
                batch_seq: 1,
                agent_start_ms: 1_700_000_000_000,
                samples: vec![],
            },
            MetricBatch {
                node_id: "node-1".into(),
                batch_seq: 2,
                agent_start_ms: 1_700_000_000_000,
                samples: vec![],
            },
        ];

        let mut ack_stream = client
            .stream_metrics(tokio_stream::iter(batches))
            .await
            .unwrap()
            .into_inner();

        let ack = ack_stream.next().await.unwrap().unwrap();
        assert_eq!(ack.batch_seq, 2);
        assert!(ack_stream.next().await.is_none());
        assert_eq!(queue_rx.recv().await.unwrap().batch.batch_seq, 2);
        let _ = shutdown_tx.send(());
    }

    #[tokio::test]
    async fn stream_metrics_pauses_acks_under_queue_backpressure() {
        let (addr, mut queue_rx, _live, shutdown_tx) = spawn_test_server(1).await;
        let endpoint = format!("http://{addr}");
        let mut client = TelemetryServiceClient::connect(endpoint).await.unwrap();

        let (batch_tx, batch_rx) = mpsc::channel(4);
        let mut ack_stream = client
            .stream_metrics(ReceiverStream::new(batch_rx))
            .await
            .unwrap()
            .into_inner();

        batch_tx
            .send(MetricBatch {
                node_id: "node-1".into(),
                batch_seq: 1,
                agent_start_ms: 1_700_000_000_000,
                samples: vec![],
            })
            .await
            .unwrap();
        let ack1 = timeout(Duration::from_secs(1), ack_stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(ack1.batch_seq, 1);

        batch_tx
            .send(MetricBatch {
                node_id: "node-1".into(),
                batch_seq: 2,
                agent_start_ms: 1_700_000_000_000,
                samples: vec![],
            })
            .await
            .unwrap();

        assert!(
            timeout(Duration::from_millis(80), ack_stream.next())
                .await
                .is_err(),
            "second batch should not be acknowledged while queue is full"
        );

        assert_eq!(queue_rx.recv().await.unwrap().batch.batch_seq, 1);

        let ack2 = timeout(Duration::from_secs(1), ack_stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(ack2.batch_seq, 2);
        assert_eq!(queue_rx.recv().await.unwrap().batch.batch_seq, 2);

        drop(batch_tx);
        let _ = shutdown_tx.send(());
    }

    #[tokio::test]
    async fn heartbeat_returns_server_timestamp() {
        let (addr, _queue_rx, _live, shutdown_tx) = spawn_test_server(4).await;
        let endpoint = format!("http://{addr}");
        let mut client = TelemetryServiceClient::connect(endpoint).await.unwrap();

        let response = client
            .heartbeat(HeartbeatRequest {
                node_id: "node-1".into(),
                agent_version: "0.1.0".into(),
                timestamp_ms: 1_700_000_000_000,
            })
            .await
            .unwrap()
            .into_inner();

        assert!(response.server_time_ms > 0);
        let _ = shutdown_tx.send(());
    }

    #[tokio::test]
    async fn subscribe_live_streams_updates_and_respects_node_filter() {
        let (addr, _queue_rx, live, shutdown_tx) = spawn_test_server(4).await;
        let endpoint = format!("http://{addr}");

        let mut all_client = LiveFeedServiceClient::connect(endpoint.clone())
            .await
            .unwrap();
        let mut filtered_client = LiveFeedServiceClient::connect(endpoint).await.unwrap();

        let mut all_stream = all_client
            .subscribe_live(LiveRequest {
                node_id: String::new(),
            })
            .await
            .unwrap()
            .into_inner();

        let mut node1_stream = filtered_client
            .subscribe_live(LiveRequest {
                node_id: "node-1".into(),
            })
            .await
            .unwrap()
            .into_inner();

        // Pequeña espera para asegurar que las tareas de suscripción estén registradas.
        sleep(Duration::from_millis(20)).await;

        live.publish(LiveUpdate {
            node_id: "node-2".into(),
            timestamp_ms: 100,
            update: None,
        });
        live.publish(LiveUpdate {
            node_id: "node-1".into(),
            timestamp_ms: 200,
            update: None,
        });

        let u1 = timeout(Duration::from_secs(1), all_stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let u2 = timeout(Duration::from_secs(1), all_stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(u1.node_id, "node-2");
        assert_eq!(u2.node_id, "node-1");

        // El suscriptor filtrado solo recibe node-1.
        let f1 = timeout(Duration::from_secs(1), node1_stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(f1.node_id, "node-1");
        assert_eq!(f1.timestamp_ms, 200);

        let _ = shutdown_tx.send(());
    }

    #[tokio::test]
    async fn heartbeat_rejects_empty_or_control_char_node_id() {
        let (addr, _queue_rx, _live, shutdown_tx) = spawn_test_server(4).await;
        let endpoint = format!("http://{addr}");
        let mut client = TelemetryServiceClient::connect(endpoint).await.unwrap();

        for invalid in ["", "   ", "node-1\nbad"] {
            let status = client
                .heartbeat(HeartbeatRequest {
                    node_id: invalid.into(),
                    agent_version: "0.1.0".into(),
                    timestamp_ms: 1_700_000_000_000,
                })
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::InvalidArgument);
        }

        let _ = shutdown_tx.send(());
    }
}
