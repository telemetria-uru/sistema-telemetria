//! Monitor de latidos con plazo de 15 s por nodo (variable 11, Figuras 4.6 y 4.8, issue #25).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use telemetry_proto::v1::live_update::Update;
use telemetry_proto::v1::{LiveUpdate, NodeStatus as ProtoNodeStatus, NodeStatusEvent};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};
use tracing::{info, warn};

use crate::influx::InfluxWriter;
use crate::point::MetricPoint;
use crate::registry::{NodeRegistry, NodeState, NodeStatus};

/// Plazo por defecto de inactividad por nodo (3 latidos perdidos de 5 s = 15 s, Figura 4.8).
pub const DEFAULT_HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(15);

/// Capacidad del canal de eventos hacia la tarea de vigilancia.
const MONITOR_CHANNEL_CAPACITY: usize = 256;
/// Capacidad de la cola desacoplada para persistir `node_status` sin bloquear el monitor.
const STATUS_PERSIST_CAPACITY: usize = 256;

#[derive(Debug)]
struct ResetCommand {
    node_id: String,
    agent_version: String,
    heartbeat_ms: i64,
}

/// Manejador clonable de `HeartbeatMonitor` para reiniciar plazos desde `IngestService`.
#[derive(Debug, Clone)]
pub struct HeartbeatMonitor {
    tx: mpsc::Sender<ResetCommand>,
}

impl HeartbeatMonitor {
    /// Inicia la tarea de vigilancia de plazos por nodo y devuelve el manejador y su `JoinHandle`.
    ///
    /// Cada transición `Active`/`Inactive` publica primero el evento en vivo (`on_status_event`)
    /// y encola la escritura de `node_status` hacia `influx_writer` sin bloquear el bucle de
    /// detección ante eventuales bloqueos de la base de datos.
    #[must_use]
    pub fn spawn<F>(
        registry: Arc<NodeRegistry>,
        timeout: Duration,
        influx_writer: Option<InfluxWriter>,
        on_status_event: F,
    ) -> (Self, JoinHandle<()>)
    where
        F: FnMut(LiveUpdate) + Send + 'static,
    {
        let (tx, rx) = mpsc::channel(MONITOR_CHANNEL_CAPACITY);
        let status_sink = influx_writer.map(spawn_status_persister);
        let handle = tokio::spawn(run_monitor_loop(
            registry,
            timeout,
            status_sink,
            on_status_event,
            rx,
        ));
        (Self { tx }, handle)
    }

    /// Reinicia el plazo de inactividad de `node_id` tras recibir un latido.
    pub async fn reset(&self, node_id: String, agent_version: String, heartbeat_ms: i64) {
        let cmd = ResetCommand {
            node_id,
            agent_version,
            heartbeat_ms,
        };
        if self.tx.send(cmd).await.is_err() {
            warn!("heartbeat monitor task has stopped");
        }
    }
}

/// Tarea dedicada que reenvía puntos `node_status` a `InfluxWriter` sin bloquear `HeartbeatMonitor`.
fn spawn_status_persister(writer: InfluxWriter) -> mpsc::Sender<MetricPoint> {
    let (tx, mut rx) = mpsc::channel::<MetricPoint>(STATUS_PERSIST_CAPACITY);
    tokio::spawn(async move {
        while let Some(point) = rx.recv().await {
            if let Err(err) = writer.write(vec![point]).await {
                warn!(error = %err, "failed to persist node_status point");
            }
        }
    });
    tx
}

async fn run_monitor_loop<F>(
    registry: Arc<NodeRegistry>,
    timeout: Duration,
    status_sink: Option<mpsc::Sender<MetricPoint>>,
    mut on_status_event: F,
    mut rx: mpsc::Receiver<ResetCommand>,
) where
    F: FnMut(LiveUpdate),
{
    let mut deadlines: HashMap<String, Instant> = HashMap::new();
    info!(
        timeout_ms = timeout.as_millis(),
        "heartbeat monitor started"
    );

    loop {
        let next_expiry = deadlines.values().copied().min();

        match next_expiry {
            Some(deadline) => {
                tokio::select! {
                    maybe_cmd = rx.recv() => {
                        match maybe_cmd {
                            Some(cmd) => {
                                handle_reset(
                                    &registry,
                                    timeout,
                                    &mut deadlines,
                                    status_sink.as_ref(),
                                    &mut on_status_event,
                                    cmd,
                                );
                            }
                            None => break,
                        }
                    }
                    () = sleep_until(deadline) => {
                        expire_due_nodes(
                            &registry,
                            &mut deadlines,
                            status_sink.as_ref(),
                            &mut on_status_event,
                        );
                    }
                }
            }
            None => match rx.recv().await {
                Some(cmd) => {
                    handle_reset(
                        &registry,
                        timeout,
                        &mut deadlines,
                        status_sink.as_ref(),
                        &mut on_status_event,
                        cmd,
                    );
                }
                None => break,
            },
        }
    }

    info!("heartbeat monitor stopped");
}

fn handle_reset<F>(
    registry: &NodeRegistry,
    timeout: Duration,
    deadlines: &mut HashMap<String, Instant>,
    status_sink: Option<&mpsc::Sender<MetricPoint>>,
    on_status_event: &mut F,
    cmd: ResetCommand,
) where
    F: FnMut(LiveUpdate),
{
    deadlines.insert(cmd.node_id.clone(), Instant::now() + timeout);

    let (became_active, state) =
        registry.record_heartbeat(&cmd.node_id, &cmd.agent_version, cmd.heartbeat_ms);
    if became_active {
        info!(node_id = %state.node_id, "node became active");
        emit_status_change(&state, cmd.heartbeat_ms, status_sink, on_status_event);
    }
}

fn expire_due_nodes<F>(
    registry: &NodeRegistry,
    deadlines: &mut HashMap<String, Instant>,
    status_sink: Option<&mpsc::Sender<MetricPoint>>,
    on_status_event: &mut F,
) where
    F: FnMut(LiveUpdate),
{
    let now = Instant::now();
    let expired: Vec<String> = deadlines
        .iter()
        .filter(|&(_, &deadline)| deadline <= now)
        .map(|(node_id, _)| node_id.clone())
        .collect();

    let event_ms = current_unix_time_ms();
    for node_id in expired {
        deadlines.remove(&node_id);
        if let Some(state) = registry.set_status(&node_id, NodeStatus::Inactive) {
            warn!(node_id = %state.node_id, "heartbeat deadline expired, node marked inactive");
            emit_status_change(&state, event_ms, status_sink, on_status_event);
        }
    }
}

fn emit_status_change<F>(
    state: &NodeState,
    timestamp_ms: i64,
    status_sink: Option<&mpsc::Sender<MetricPoint>>,
    on_status_event: &mut F,
) where
    F: FnMut(LiveUpdate),
{
    let (active_flag, proto_status) = match state.status {
        NodeStatus::Active => (1_u64, ProtoNodeStatus::Active),
        NodeStatus::Inactive => (0_u64, ProtoNodeStatus::Inactive),
    };

    // 1. Publicar primero en vivo: la detección de nodos inactivos no puede quedar detenida por InfluxDB.
    let update = LiveUpdate {
        node_id: state.node_id.clone(),
        timestamp_ms,
        update: Some(Update::StatusEvent(NodeStatusEvent {
            status: proto_status as i32,
            last_heartbeat_ms: state.last_heartbeat_ms,
            agent_version: state.agent_version.clone(),
        })),
    };
    on_status_event(update);

    // 2. Persistir de forma no bloqueante en la cola dedicada de `node_status`.
    if let Some(sink) = status_sink {
        let mut point = MetricPoint::new("node_status", &state.node_id, timestamp_ms)
            .with_u64("active", active_flag)
            .with_u64(
                "last_heartbeat_ms",
                u64::try_from(state.last_heartbeat_ms).unwrap_or(0),
            );
        if !state.agent_version.is_empty() {
            point = point.with_text("agent_version", &state.agent_version);
        }
        if let Err(err) = sink.try_send(point) {
            warn!(
                node_id = %state.node_id,
                error = %err,
                "status persistence queue full or closed; live event was still published"
            );
        }
    }
}

fn current_unix_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::influx::InfluxConfig;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc as test_mpsc;
    use tokio::time::{sleep, timeout};

    #[tokio::test]
    async fn marks_node_inactive_on_timeout_and_recovers_on_new_heartbeat() {
        let registry = Arc::new(NodeRegistry::new());
        let (events_tx, mut events_rx) = test_mpsc::unbounded_channel::<LiveUpdate>();

        // Simula touch previo al primer latido: el primer heartbeat debe seguir emitiendo Active.
        registry.touch("node-3", 1);

        let (monitor, handle) = HeartbeatMonitor::spawn(
            Arc::clone(&registry),
            Duration::from_millis(80),
            None,
            move |update| {
                let _ = events_tx.send(update);
            },
        );

        // 1. Primer latido -> activo.
        monitor.reset("node-3".into(), "0.1.0".into(), 1_000).await;
        let ev1 = timeout(Duration::from_secs(1), events_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let Some(Update::StatusEvent(se1)) = ev1.update else {
            panic!("expected StatusEvent");
        };
        assert_eq!(se1.status, ProtoNodeStatus::Active as i32);

        // 2. Nuevo latido antes de 80 ms reinicia el plazo (no debe vencer).
        sleep(Duration::from_millis(40)).await;
        monitor.reset("node-3".into(), "0.1.0".into(), 2_000).await;
        assert!(
            timeout(Duration::from_millis(45), events_rx.recv())
                .await
                .is_err(),
            "heartbeat reset should prevent early expiration"
        );

        // 3. Sin más latidos -> vence el plazo y marca inactivo.
        let ev2 = timeout(Duration::from_secs(1), events_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let Some(Update::StatusEvent(se2)) = ev2.update else {
            panic!("expected StatusEvent");
        };
        assert_eq!(se2.status, ProtoNodeStatus::Inactive as i32);
        assert_eq!(registry.snapshot()[0].status, NodeStatus::Inactive);

        // 4. Reinicio del agente -> nuevo latido recupera estado activo.
        monitor.reset("node-3".into(), "0.1.0".into(), 3_000).await;
        let ev3 = timeout(Duration::from_secs(1), events_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let Some(Update::StatusEvent(se3)) = ev3.update else {
            panic!("expected StatusEvent");
        };
        assert_eq!(se3.status, ProtoNodeStatus::Active as i32);
        assert_eq!(registry.snapshot()[0].status, NodeStatus::Active);

        drop(monitor);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn detection_is_not_blocked_when_influxdb_hangs() {
        // Servidor TCP que acepta conexiones y nunca responde (simula InfluxDB colgado).
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stalled_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });

        let mut cfg = InfluxConfig::new(format!("http://{addr}"), "org", "bucket", "token");
        cfg.max_points = 1;
        cfg.request_timeout = Duration::from_secs(30);
        let (writer, writer_handle) = InfluxWriter::spawn(cfg);

        let registry = Arc::new(NodeRegistry::new());
        let (events_tx, mut events_rx) = test_mpsc::unbounded_channel::<LiveUpdate>();
        let (monitor, monitor_handle) = HeartbeatMonitor::spawn(
            Arc::clone(&registry),
            Duration::from_millis(60),
            Some(writer),
            move |update| {
                let _ = events_tx.send(update);
            },
        );

        monitor.reset("node-9".into(), "0.1.0".into(), 1_000).await;
        let ev1 = timeout(Duration::from_millis(200), events_rx.recv())
            .await
            .expect("Active event must not block on stalled InfluxDB")
            .unwrap();
        assert_eq!(ev1.node_id, "node-9");

        let ev2 = timeout(Duration::from_millis(300), events_rx.recv())
            .await
            .expect("Inactive event must still fire on time while InfluxDB is stalled")
            .unwrap();
        let Some(Update::StatusEvent(se2)) = ev2.update else {
            panic!("expected StatusEvent");
        };
        assert_eq!(se2.status, ProtoNodeStatus::Inactive as i32);

        drop(monitor);
        monitor_handle.await.unwrap();
        writer_handle.abort();
        stalled_task.abort();
    }
}
