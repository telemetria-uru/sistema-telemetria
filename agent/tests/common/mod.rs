//! Servidor de ingesta de prueba: registra lo que recibe y permite simular caídas.
#![allow(dead_code)] // Cada archivo de pruebas usa una parte.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent::config::AgentConfig;
use telemetry_proto::v1::telemetry_service_server::{TelemetryService, TelemetryServiceServer};
use telemetry_proto::v1::{BatchAck, HeartbeatRequest, HeartbeatResponse, MetricBatch};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};

#[derive(Default)]
pub struct Recorded {
    pub batches: Mutex<Vec<MetricBatch>>,
    pub heartbeats: Mutex<Vec<HeartbeatRequest>>,
    pub streams: AtomicU64,
    /// Recibe los lotes sin responder el acuse.
    pub withhold_acks: AtomicBool,
    /// No envía los encabezados de respuesta hasta recibir el primer lote.
    pub late_headers: AtomicBool,
    /// Rechaza uno de cada N latidos con UNAVAILABLE; 0: ninguno.
    pub reject_one_in: AtomicU64,
    /// Demora de cada respuesta a un latido.
    pub delay_ms: AtomicU64,
}

impl Recorded {
    pub fn seqs(&self) -> Vec<u64> {
        self.batches
            .lock()
            .unwrap()
            .iter()
            .map(|b| b.batch_seq)
            .collect()
    }

    pub fn samples(&self) -> usize {
        self.batches
            .lock()
            .unwrap()
            .iter()
            .map(|b| b.samples.len())
            .sum()
    }
}

struct Service(Arc<Recorded>);

#[tonic::async_trait]
impl TelemetryService for Service {
    type StreamMetricsStream = Pin<Box<dyn Stream<Item = Result<BatchAck, Status>> + Send>>;

    async fn stream_metrics(
        &self,
        request: Request<Streaming<MetricBatch>>,
    ) -> Result<Response<Self::StreamMetricsStream>, Status> {
        self.0.streams.fetch_add(1, Ordering::SeqCst);
        let recorded = self.0.clone();
        let mut batches = request.into_inner();
        let (tx, rx) = mpsc::channel(16);
        let handle = move |batch: MetricBatch| {
            let ack = BatchAck {
                batch_seq: batch.batch_seq,
            };
            recorded.batches.lock().unwrap().push(batch);
            (!recorded.withhold_acks.load(Ordering::SeqCst)).then_some(ack)
        };
        if self.0.late_headers.load(Ordering::SeqCst)
            && let Some(batch) = batches.message().await?
            && let Some(ack) = handle(batch)
        {
            tx.send(Ok(ack)).await.unwrap();
        }
        tokio::spawn(async move {
            while let Some(Ok(batch)) = batches.next().await {
                if let Some(ack) = handle(batch)
                    && tx.send(Ok(ack)).await.is_err()
                {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        tokio::time::sleep(Duration::from_millis(
            self.0.delay_ms.load(Ordering::SeqCst),
        ))
        .await;
        let count = {
            let mut heartbeats = self.0.heartbeats.lock().unwrap();
            heartbeats.push(request.into_inner());
            heartbeats.len() as u64
        };
        let one_in = self.0.reject_one_in.load(Ordering::SeqCst);
        if one_in > 0 && count.is_multiple_of(one_in) {
            return Err(Status::unavailable("injected failure"));
        }
        Ok(Response::new(HeartbeatResponse {
            server_time_ms: agent::now_ms(),
        }))
    }
}

pub struct TestServer {
    pub addr: SocketAddr,
    runtime: Option<tokio::runtime::Runtime>,
    _task: JoinHandle<()>,
}

impl TestServer {
    /// `port` 0: uno libre. Corre en su propio runtime para que `kill` corte las conexiones de golpe.
    pub fn start(port: u16, recorded: Arc<Recorded>) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let std_listener = {
            let socket = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
            socket.set_nonblocking(true).unwrap();
            socket
        };
        let addr = std_listener.local_addr().unwrap();
        let task = runtime.spawn(async move {
            let listener = TcpListener::from_std(std_listener).unwrap();
            tonic::transport::Server::builder()
                .add_service(TelemetryServiceServer::new(Service(recorded)))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        Self {
            addr,
            runtime: Some(runtime),
            _task: task,
        }
    }

    pub fn kill(mut self) {
        self.runtime.take().unwrap().shutdown_background();
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

pub fn config(port: u16, extra: &str) -> AgentConfig {
    AgentConfig::parse(&format!(
        "node_id = \"node-test\"\nserver_addr = \"http://127.0.0.1:{port}\"\niface = \"lo\"\nbatch_interval_s = 1\n{extra}"
    ))
    .unwrap()
}

pub async fn wait_until(what: &str, limit: Duration, condition: impl Fn() -> bool) {
    let deadline = tokio::time::Instant::now() + limit;
    while !condition() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for: {what}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
