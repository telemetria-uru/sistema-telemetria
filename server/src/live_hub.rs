//! Concentrador `LiveHub` en `api-consulta`: se suscribe a `LiveFeedService` (gRPC :50051)
//! y reenvía actualizaciones JSON a las sesiones WebSocket `/ws/live` (Figura 4.6, issue #28).

use std::time::Duration;

use serde::Serialize;
use telemetry_proto::v1::live_feed_service_client::LiveFeedServiceClient;
use telemetry_proto::v1::live_update::Update;
use telemetry_proto::v1::{
    LiveMetrics, LiveRequest, LiveUpdate, NodeStatus, NodeStatusEvent, Protocol,
};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio::time::sleep;
use tokio_stream::StreamExt;
use tracing::{debug, info, warn};

/// Capacidad por defecto del canal interno de difusión hacia sesiones WebSocket.
pub const DEFAULT_HUB_CAPACITY: usize = 256;
/// URL por defecto de `LiveFeedService` en `ingesta-grpc`.
pub const DEFAULT_LIVE_FEED_URL: &str = "http://127.0.0.1:50051";

const INITIAL_RECONNECT_DELAY: Duration = Duration::from_secs(1);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(15);

/// Mensaje JSON enviado a los clientes WebSocket del dashboard.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsLiveMessage {
    pub node_id: String,
    pub timestamp_ms: i64,
    #[serde(flatten)]
    pub payload: WsLivePayload,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum WsLivePayload {
    Metrics {
        metrics: WsMetrics,
    },
    StatusEvent {
        status: &'static str,
        #[serde(rename = "lastHeartbeatMs")]
        last_heartbeat_ms: i64,
        #[serde(rename = "agentVersion")]
        agent_version: String,
    },
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsMetrics {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu: Option<WsCpu>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub load: Option<WsLoad>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory: Option<WsMemory>,
    pub disks: Vec<WsDisk>,
    pub net: Vec<WsNet>,
    pub requests: Vec<WsRequests>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overhead: Option<WsOverhead>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsCpu {
    pub total_pct: f32,
    pub per_core_pct: Vec<f32>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsLoad {
    pub load1: f32,
    pub load5: f32,
    pub load15: f32,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsMemory {
    pub ram_used_mb: f64,
    pub ram_used_pct: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub swap_used_mb: Option<f64>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsDisk {
    pub mount_point: String,
    pub used_gb: f64,
    pub used_pct: f64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsNet {
    pub iface: String,
    pub rx_mbps: f64,
    pub tx_mbps: f64,
    pub utilization_pct: f64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsRequests {
    pub protocol: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p50_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p95_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p99_ms: Option<f64>,
    pub throughput_rps: f64,
    pub error_rate_pct: f64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsOverhead {
    pub cpu_pct: f64,
    pub rss_mb: f64,
    pub telemetry_kbps: f64,
}

impl WsLiveMessage {
    /// Convierte un `LiveUpdate` protobuf en el mensaje JSON del WebSocket.
    #[must_use]
    pub fn from_proto(update: &LiveUpdate) -> Option<Self> {
        let payload = match update.update.as_ref()? {
            Update::Metrics(m) => WsLivePayload::Metrics {
                metrics: map_metrics(m),
            },
            Update::StatusEvent(ev) => map_status_event(ev),
        };

        Some(Self {
            node_id: update.node_id.clone(),
            timestamp_ms: update.timestamp_ms,
            payload,
        })
    }
}

fn map_metrics(m: &LiveMetrics) -> WsMetrics {
    WsMetrics {
        cpu: m.cpu.as_ref().map(|c| WsCpu {
            total_pct: c.total_pct,
            per_core_pct: c.per_core_pct.clone(),
        }),
        load: m.load.as_ref().map(|l| WsLoad {
            load1: l.load1,
            load5: l.load5,
            load15: l.load15,
        }),
        memory: m.memory.as_ref().map(|mem| WsMemory {
            ram_used_mb: mem.ram_used_mb,
            ram_used_pct: mem.ram_used_pct,
            swap_used_mb: mem.swap_used_mb,
        }),
        disks: m
            .disks
            .iter()
            .map(|d| WsDisk {
                mount_point: d.mount_point.clone(),
                used_gb: d.used_gb,
                used_pct: d.used_pct,
            })
            .collect(),
        net: m
            .net
            .iter()
            .map(|n| WsNet {
                iface: n.iface.clone(),
                rx_mbps: n.rx_mbps,
                tx_mbps: n.tx_mbps,
                utilization_pct: n.utilization_pct,
            })
            .collect(),
        requests: m
            .requests
            .iter()
            .map(|r| WsRequests {
                protocol: match Protocol::try_from(r.protocol) {
                    Ok(Protocol::Http1) => "http1",
                    Ok(Protocol::Grpc) => "grpc",
                    _ => "unspecified",
                },
                p50_ms: r.p50_ms,
                p95_ms: r.p95_ms,
                p99_ms: r.p99_ms,
                throughput_rps: r.throughput_rps,
                error_rate_pct: r.error_rate_pct,
            })
            .collect(),
        overhead: m.overhead.as_ref().map(|o| WsOverhead {
            cpu_pct: o.cpu_pct,
            rss_mb: o.rss_mb,
            telemetry_kbps: o.telemetry_kbps,
        }),
    }
}

fn map_status_event(ev: &NodeStatusEvent) -> WsLivePayload {
    let status = match NodeStatus::try_from(ev.status) {
        Ok(NodeStatus::Active) => "active",
        Ok(NodeStatus::Inactive) => "inactive",
        _ => "unspecified",
    };
    WsLivePayload::StatusEvent {
        status,
        last_heartbeat_ms: ev.last_heartbeat_ms,
        agent_version: ev.agent_version.clone(),
    }
}

/// Concentrador compartido de sesiones WebSocket alimentado por `LiveFeedService`.
#[derive(Debug, Clone)]
pub struct LiveHub {
    tx: broadcast::Sender<WsLiveMessage>,
}

impl Default for LiveHub {
    fn default() -> Self {
        Self::new(DEFAULT_HUB_CAPACITY)
    }
}

impl LiveHub {
    /// Crea un concentrador con capacidad acotada (mínimo 1).
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let (tx, _rx) = broadcast::channel(capacity.max(1));
        Self { tx }
    }

    /// Publica un mensaje en vivo hacia todas las sesiones WebSocket activas.
    pub fn publish(&self, message: WsLiveMessage) -> usize {
        self.tx.send(message).unwrap_or(0)
    }

    /// Registra una nueva sesión WebSocket devolviendo su receptor independiente.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<WsLiveMessage> {
        self.tx.subscribe()
    }

    /// Inicia la tarea en segundo plano que se suscribe a `LiveFeedService` con reconexión exponencial.
    #[must_use]
    pub fn spawn_grpc_subscriber(&self, live_feed_url: String) -> JoinHandle<()> {
        let hub = self.clone();
        tokio::spawn(async move {
            let mut backoff = INITIAL_RECONNECT_DELAY;

            loop {
                info!(url = %live_feed_url, "connecting to LiveFeedService");
                match LiveFeedServiceClient::connect(live_feed_url.clone()).await {
                    Ok(mut client) => match client
                        .subscribe_live(LiveRequest {
                            node_id: String::new(),
                        })
                        .await
                    {
                        Ok(response) => {
                            info!(url = %live_feed_url, "subscribed to LiveFeedService");
                            backoff = INITIAL_RECONNECT_DELAY;
                            let mut stream = response.into_inner();
                            while let Some(item) = stream.next().await {
                                match item {
                                    Ok(update) => {
                                        if let Some(msg) = WsLiveMessage::from_proto(&update) {
                                            let sent = hub.publish(msg);
                                            debug!(
                                                node_id = %update.node_id,
                                                ws_sessions = sent,
                                                "forwarded live update to websocket hub"
                                            );
                                        }
                                    }
                                    Err(err) => {
                                        warn!(error = %err, "LiveFeedService stream error");
                                        break;
                                    }
                                }
                            }
                            warn!("LiveFeedService stream ended, scheduling reconnect");
                        }
                        Err(err) => {
                            warn!(error = %err, "failed to subscribe to LiveFeedService");
                        }
                    },
                    Err(err) => {
                        warn!(error = %err, url = %live_feed_url, "failed to connect to LiveFeedService");
                    }
                }

                sleep(backoff).await;
                backoff = (backoff.saturating_mul(2)).min(MAX_RECONNECT_DELAY);
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use telemetry_proto::v1::LiveCpu;

    #[test]
    fn maps_proto_metrics_and_status_events_to_json() {
        let metrics_proto = LiveUpdate {
            node_id: "nodo-1".into(),
            timestamp_ms: 1_700_000_000_000,
            update: Some(Update::Metrics(LiveMetrics {
                cpu: Some(LiveCpu {
                    total_pct: 41.5,
                    per_core_pct: vec![40.0, 43.0],
                }),
                ..Default::default()
            })),
        };

        let ws_metrics = WsLiveMessage::from_proto(&metrics_proto).unwrap();
        let json = serde_json::to_value(&ws_metrics).unwrap();
        assert_eq!(json["nodeId"], "nodo-1");
        assert_eq!(json["type"], "metrics");
        assert_eq!(json["metrics"]["cpu"]["totalPct"], 41.5);

        let status_proto = LiveUpdate {
            node_id: "nodo-3".into(),
            timestamp_ms: 1_700_000_015_000,
            update: Some(Update::StatusEvent(NodeStatusEvent {
                status: NodeStatus::Inactive as i32,
                last_heartbeat_ms: 1_700_000_000_000,
                agent_version: "0.1.0".into(),
            })),
        };
        let ws_status = WsLiveMessage::from_proto(&status_proto).unwrap();
        let json = serde_json::to_value(&ws_status).unwrap();
        assert_eq!(json["type"], "statusEvent");
        assert_eq!(json["status"], "inactive");
    }
}
