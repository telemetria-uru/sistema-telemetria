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
    /// Cada transición `Active`/`Inactive` escribe `node_status` en `influx_writer` (si está
    /// presente) e invoca `on_status_event` con el `LiveUpdate` correspondiente.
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
        let handle = tokio::spawn(run_monitor_loop(
            registry,
            timeout,
            influx_writer,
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

async fn run_monitor_loop<F>(
    registry: Arc<NodeRegistry>,
    timeout: Duration,
    influx_writer: Option<InfluxWriter>,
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
                                    influx_writer.as_ref(),
                                    &mut on_status_event,
                                    cmd,
                                ).await;
                            }
                            None => break,
                        }
                    }
                    () = sleep_until(deadline) => {
                        expire_due_nodes(
                            &registry,
                            &mut deadlines,
                            influx_writer.as_ref(),
                            &mut on_status_event,
                        ).await;
                    }
                }
            }
            None => match rx.recv().await {
                Some(cmd) => {
                    handle_reset(
                        &registry,
                        timeout,
                        &mut deadlines,
                        influx_writer.as_ref(),
                        &mut on_status_event,
                        cmd,
                    )
                    .await;
                }
                None => break,
            },
        }
    }

    info!("heartbeat monitor stopped");
}

async fn handle_reset<F>(
    registry: &NodeRegistry,
    timeout: Duration,
    deadlines: &mut HashMap<String, Instant>,
    influx_writer: Option<&InfluxWriter>,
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
        emit_status_change(&state, cmd.heartbeat_ms, influx_writer, on_status_event).await;
    }
}

async fn expire_due_nodes<F>(
    registry: &NodeRegistry,
    deadlines: &mut HashMap<String, Instant>,
    influx_writer: Option<&InfluxWriter>,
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
            emit_status_change(&state, event_ms, influx_writer, on_status_event).await;
        }
    }
}

async fn emit_status_change<F>(
    state: &NodeState,
    timestamp_ms: i64,
    influx_writer: Option<&InfluxWriter>,
    on_status_event: &mut F,
) where
    F: FnMut(LiveUpdate),
{
    let (active_flag, proto_status) = match state.status {
        NodeStatus::Active => (1_u64, ProtoNodeStatus::Active),
        NodeStatus::Inactive => (0_u64, ProtoNodeStatus::Inactive),
    };

    if let Some(writer) = influx_writer {
        let mut point = MetricPoint::new("node_status", &state.node_id, timestamp_ms)
            .with_u64("active", active_flag);
        if !state.agent_version.is_empty() {
            point = point.with_text("agent_version", &state.agent_version);
        }
        if let Err(err) = writer.write(vec![point]).await {
            warn!(node_id = %state.node_id, error = %err, "failed to write node_status point");
        }
    }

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
}

fn current_unix_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc as test_mpsc;
    use tokio::time::{sleep, timeout};

    #[tokio::test]
    async fn marks_node_inactive_on_timeout_and_recovers_on_new_heartbeat() {
        let registry = Arc::new(NodeRegistry::new());
        let (events_tx, mut events_rx) = test_mpsc::unbounded_channel::<LiveUpdate>();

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
}
