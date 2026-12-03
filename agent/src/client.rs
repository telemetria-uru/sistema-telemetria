use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use anyhow::Result;
use hyper_util::rt::TokioIo;
use telemetry_proto::v1::HeartbeatRequest;
use telemetry_proto::v1::telemetry_service_client::TelemetryServiceClient;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Status};
use tracing::{debug, info, warn};

use crate::buffer::BatchBuffer;
use crate::config::AgentConfig;
use crate::now_ms;

const HEARTBEAT_PERIOD: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Detecta un servidor que desaparece sin cerrar la conexión (corte de red o de energía).
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(5);

/// Cliente gRPC: envía los lotes por `StreamMetrics`, el latido por `Heartbeat` y se reconecta solo.
pub struct TelemetryClient {
    node_id: String,
    endpoint: Endpoint,
    host: String,
    port: u16,
    buffer: Arc<BatchBuffer>,
    tx_bytes: Arc<AtomicU64>,
}

impl TelemetryClient {
    pub fn new(
        config: &AgentConfig,
        buffer: Arc<BatchBuffer>,
        tx_bytes: Arc<AtomicU64>,
    ) -> Result<Self> {
        let (host, port) = config.server_host_port()?;
        let endpoint = Endpoint::from_shared(config.server_addr.clone())?
            .http2_keep_alive_interval(KEEP_ALIVE_INTERVAL)
            .keep_alive_timeout(KEEP_ALIVE_TIMEOUT)
            .keep_alive_while_idle(true);
        Ok(Self {
            node_id: config.node_id.clone(),
            endpoint,
            host,
            port,
            buffer,
            tx_bytes,
        })
    }

    /// Mantiene la sesión con el servidor; entre intentos espera de 1 s a 30 s.
    pub async fn run(self) {
        let mut backoff = Backoff::default();
        loop {
            match self.connect().await {
                Ok(channel) => {
                    let status = self.session(channel, &mut backoff).await;
                    warn!(code = ?status.code(), message = status.message(), "telemetry session ended");
                }
                Err(error) => {
                    warn!(error = format!("{error:#}"), "cannot connect to the server")
                }
            }
            let wait = backoff.next_wait();
            debug!(?wait, "waiting before reconnecting");
            sleep(wait).await;
        }
    }

    async fn connect(&self) -> Result<Channel> {
        // El conector no toma prestado `self`: tonic lo conserva en el canal.
        let (host, port, tx_bytes) = (self.host.clone(), self.port, self.tx_bytes.clone());
        let connector = tower::service_fn(move |_| {
            let (host, tx_bytes) = (host.clone(), tx_bytes.clone());
            async move {
                let stream = timeout(CONNECT_TIMEOUT, TcpStream::connect((host, port))).await??;
                stream.set_nodelay(true)?;
                io::Result::Ok(TokioIo::new(CountedStream { stream, tx_bytes }))
            }
        });
        Ok(self.endpoint.connect_with_connector(connector).await?)
    }

    /// Una conexión: latido inicial, reenvío de lo pendiente y operación normal hasta el primer fallo.
    async fn session(&self, channel: Channel, backoff: &mut Backoff) -> Status {
        let client = TelemetryServiceClient::new(channel);
        if let Err(status) = self.heartbeat(client.clone()).await {
            return status;
        }
        info!(
            node_id = self.node_id,
            pending = self.buffer.pending(),
            "connected to the server"
        );
        self.buffer.rewind();

        // Capacidad 1: si el servidor deja de leer, los lotes se acumulan en BatchBuffer y no aquí.
        let (tx, rx) = mpsc::channel(1);
        let send = async {
            while let Ok(permit) = tx.reserve().await {
                permit.send(self.buffer.next_batch().await);
            }
            Status::unavailable("outgoing stream closed")
        };
        let mut stream_client = client.clone();
        let receive = async {
            let mut acks = match stream_client.stream_metrics(ReceiverStream::new(rx)).await {
                Ok(response) => response.into_inner(),
                Err(status) => return status,
            };
            loop {
                match acks.message().await {
                    Ok(Some(ack)) => {
                        self.buffer.ack(ack.batch_seq);
                        backoff.reset();
                    }
                    Ok(None) => return Status::unavailable("server closed the stream"),
                    Err(status) => return status,
                }
            }
        };
        let beat = async {
            let mut ticks = interval(HEARTBEAT_PERIOD);
            ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
            ticks.tick().await; // el primero es inmediato y ya se envió
            loop {
                ticks.tick().await;
                if let Err(status) = self.heartbeat(client.clone()).await {
                    if status.code() == Code::Unavailable {
                        return status;
                    }
                    warn!(code = ?status.code(), message = status.message(), "heartbeat failed");
                }
            }
        };
        tokio::select! {
            status = send => status,
            status = receive => status,
            status = beat => status,
        }
    }

    async fn heartbeat(&self, mut client: TelemetryServiceClient<Channel>) -> Result<(), Status> {
        let request = Request::new(HeartbeatRequest {
            node_id: self.node_id.clone(),
            agent_version: env!("CARGO_PKG_VERSION").into(),
            timestamp_ms: now_ms(),
        });
        match timeout(HEARTBEAT_PERIOD, client.heartbeat(request)).await {
            Ok(result) => result.map(|_| ()),
            Err(_) => Err(Status::deadline_exceeded("heartbeat timed out")),
        }
    }
}

/// Espera exponencial entre intentos: 1, 2, 4, 8, 16 y 30 s.
struct Backoff(Duration);

impl Backoff {
    const MIN: Duration = Duration::from_secs(1);
    const MAX: Duration = Duration::from_secs(30);

    fn next_wait(&mut self) -> Duration {
        let wait = self.0;
        self.0 = (wait * 2).min(Self::MAX);
        wait
    }

    fn reset(&mut self) {
        self.0 = Self::MIN;
    }
}

impl Default for Backoff {
    fn default() -> Self {
        Self(Self::MIN)
    }
}

/// Conexión TCP que cuenta los bytes enviados (variable 14): mensajes, gRPC y HTTP/2, sin cabeceras TCP/IP.
struct CountedStream {
    stream: TcpStream,
    tx_bytes: Arc<AtomicU64>,
}

impl CountedStream {
    fn count(&self, result: Poll<io::Result<usize>>) -> Poll<io::Result<usize>> {
        if let Poll::Ready(Ok(written)) = result {
            self.tx_bytes.fetch_add(written as u64, Ordering::Relaxed);
        }
        result
    }
}

impl AsyncRead for CountedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for CountedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.count(result)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        self.count(result)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_from_1_to_30_seconds_and_resets() {
        let mut backoff = Backoff::default();
        let waits: Vec<u64> = (0..7).map(|_| backoff.next_wait().as_secs()).collect();
        assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30]);
        backoff.reset();
        assert_eq!(backoff.next_wait().as_secs(), 1);
    }
}
