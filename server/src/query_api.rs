//! Endpoints REST de `api-consulta` (Figura 4.6, Tabla 4.9, issue #27).
//!
//! Expone `GET /api/nodes`, `GET /api/nodes/{id}/metrics`, `GET /api/overhead` y `GET /api/events`.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::Result;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast::error::RecvError;
use tracing::{debug, warn};

use crate::flux::{
    FluxQueryClient, FluxRow, build_node_metrics_query, build_nodes_recent_metrics_query,
    build_nodes_status_query, build_overhead_query, build_prior_node_status_query,
    build_status_events_query, parse_rfc3339_ms,
};
use crate::live_hub::LiveHub;

/// Abstracción de consultas Flux para desacoplar los controladores HTTP de InfluxDB en pruebas.
pub trait MetricsStore: Send + Sync {
    fn query_flux<'a>(
        &'a self,
        flux: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<FluxRow>>> + Send + 'a>>;

    fn bucket(&self) -> &str;
}

impl MetricsStore for FluxQueryClient {
    fn query_flux<'a>(
        &'a self,
        flux: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<FluxRow>>> + Send + 'a>> {
        Box::pin(async move { self.query(flux).await })
    }

    fn bucket(&self) -> &str {
        FluxQueryClient::bucket(self)
    }
}

#[derive(Clone)]
struct ApiState {
    store: Option<Arc<dyn MetricsStore>>,
    live_hub: LiveHub,
}

/// Respuesta de `GET /api/nodes` alineada con el contrato del dashboard (#29 y #30).
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct NodeSummaryResponse {
    pub node_id: String,
    pub status: String,
    pub last_heartbeat_ms: i64,
    pub agent_version: String,
    pub cpu_pct: f64,
    pub ram_used_mb: f64,
    pub ram_used_pct: f64,
    pub throughput_rps: f64,
    pub p95_latency_ms: Option<f64>,
    pub error_rate_pct: f64,
    pub telemetry_kbps: f64,
}

/// Evento histórico de estado devuelto por `GET /api/events` (Figura 4.13).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StatusEventResponse {
    pub timestamp_ms: i64,
    pub node_id: String,
    pub status: String,
    pub agent_version: String,
}

/// Punto individual devuelto por `GET /api/nodes/{id}/metrics`.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MetricPointResponse {
    pub time: String,
    pub measurement: String,
    pub field: String,
    pub value: f64,
    pub tags: BTreeMap<String, String>,
}

/// Resumen de overhead por nodo devuelto por `GET /api/overhead` (Figura 4.15).
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct NodeOverheadResponse {
    pub node_id: String,
    pub cpu_mean_pct: f64,
    pub cpu_p95_pct: f64,
    pub ram_mean_mb: f64,
    pub ram_p95_mb: f64,
    pub telemetry_mean_kbps: f64,
    pub telemetry_p95_kbps: f64,
    pub samples: usize,
}

#[derive(Debug, Deserialize)]
pub struct NodeMetricsQuery {
    #[serde(default = "default_var")]
    pub var: String,
    #[serde(default = "default_from")]
    pub from: String,
    pub to: Option<String>,
    pub field: Option<String>,
    pub core: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct OverheadQuery {
    #[serde(default = "default_from")]
    pub from: String,
    pub to: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct EventsQuery {
    #[serde(default = "default_events_from")]
    pub from: String,
    pub to: Option<String>,
}

fn default_var() -> String {
    "cpu".to_owned()
}

fn default_from() -> String {
    "-1h".to_owned()
}

fn default_events_from() -> String {
    "-24h".to_owned()
}

#[derive(Debug, Deserialize)]
pub struct WsLiveQuery {
    pub node_id: Option<String>,
}

/// Construye el `Router` REST y WebSocket de `api-consulta` (Figura 4.6).
pub fn build_router(store: Option<Arc<dyn MetricsStore>>, live_hub: LiveHub) -> Router {
    let state = ApiState { store, live_hub };
    Router::new()
        .route("/health", get(health_handler))
        .route("/api/nodes", get(nodes_handler))
        .route("/api/nodes/{id}/metrics", get(node_metrics_handler))
        .route("/api/overhead", get(overhead_handler))
        .route("/api/events", get(events_handler))
        .route("/ws/live", get(ws_live_handler))
        .with_state(state)
}

async fn ws_live_handler(
    ws: WebSocketUpgrade,
    State(state): State<ApiState>,
    Query(query): Query<WsLiveQuery>,
) -> Response {
    let filter = query.node_id.filter(|id| !id.trim().is_empty());
    let rx = state.live_hub.subscribe();
    ws.on_upgrade(move |socket| handle_ws_session(socket, rx, filter))
}

async fn handle_ws_session(
    mut socket: WebSocket,
    mut rx: tokio::sync::broadcast::Receiver<crate::live_hub::WsLiveMessage>,
    filter_node_id: Option<String>,
) {
    debug!(?filter_node_id, "websocket session opened");

    loop {
        tokio::select! {
            recv_res = rx.recv() => {
                match recv_res {
                    Ok(msg) => {
                        if let Some(expected) = &filter_node_id
                            && msg.node_id != *expected
                        {
                            continue;
                        }
                        let Ok(text) = serde_json::to_string(&msg) else {
                            continue;
                        };
                        if socket.send(Message::Text(text.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(RecvError::Lagged(skipped)) => {
                        warn!(skipped, "websocket session lagged behind live hub");
                    }
                    Err(RecvError::Closed) => break,
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(_)) => {}
                }
            }
        }
    }

    debug!("websocket session closed");
}

async fn health_handler() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok" }))
}

async fn nodes_handler(State(state): State<ApiState>) -> Response {
    let Some(store) = &state.store else {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "influxdb is not configured",
        );
    };

    // Estado en toda la retención (30 d) y métricas actuales en los últimos 5 min.
    let status_flux = build_nodes_status_query(store.bucket());
    let recent_flux = build_nodes_recent_metrics_query(store.bucket());

    let (status_res, recent_res) = tokio::join!(
        store.query_flux(&status_flux),
        store.query_flux(&recent_flux)
    );

    match (status_res, recent_res) {
        (Ok(mut status_rows), Ok(mut recent_rows)) => {
            status_rows.append(&mut recent_rows);
            Json(aggregate_node_summaries(&status_rows)).into_response()
        }
        (Err(err), _) | (_, Err(err)) => error_response(
            StatusCode::BAD_GATEWAY,
            &format!("failed to query nodes: {err}"),
        ),
    }
}

async fn events_handler(
    State(state): State<ApiState>,
    Query(params): Query<EventsQuery>,
) -> Response {
    let Some(store) = &state.store else {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "influxdb is not configured",
        );
    };

    let flux = match build_status_events_query(store.bucket(), &params.from, params.to.as_deref()) {
        Ok(query) => query,
        Err(err) => return error_response(StatusCode::BAD_REQUEST, &err.to_string()),
    };

    match store.query_flux(&flux).await {
        Ok(rows) => Json(aggregate_status_events(&rows)).into_response(),
        Err(err) => error_response(
            StatusCode::BAD_GATEWAY,
            &format!("failed to query status events: {err}"),
        ),
    }
}

async fn node_metrics_handler(
    State(state): State<ApiState>,
    Path(node_id): Path<String>,
    Query(params): Query<NodeMetricsQuery>,
) -> Response {
    let Some(store) = &state.store else {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "influxdb is not configured",
        );
    };

    let flux = match build_node_metrics_query(
        store.bucket(),
        &node_id,
        &params.var,
        &params.from,
        params.to.as_deref(),
        params.field.as_deref(),
        params.core.as_deref(),
    ) {
        Ok(query) => query,
        Err(err) => return error_response(StatusCode::BAD_REQUEST, &err.to_string()),
    };

    let mut rows = match store.query_flux(&flux).await {
        Ok(rows) => rows,
        Err(err) => {
            return error_response(
                StatusCode::BAD_GATEWAY,
                &format!("failed to query node metrics: {err}"),
            );
        }
    };

    // Para `node_status`, anteponer el último estado previo a `from` para no dejar el gráfico vacío (#69).
    if params.var == "node_status"
        && let Ok(prior_flux) =
            build_prior_node_status_query(store.bucket(), &node_id, &params.from)
        && let Ok(mut prior_rows) = store.query_flux(&prior_flux).await
    {
        prior_rows.append(&mut rows);
        rows = prior_rows;
    }

    let points: Vec<MetricPointResponse> = rows
        .into_iter()
        .filter_map(|row| {
            let value = row.value.parse::<f64>().ok()?;
            let tags = row.tags.into_iter().collect();
            Some(MetricPointResponse {
                time: row.time,
                measurement: row.measurement,
                field: row.field,
                value,
                tags,
            })
        })
        .collect();
    Json(points).into_response()
}

async fn overhead_handler(
    State(state): State<ApiState>,
    Query(params): Query<OverheadQuery>,
) -> Response {
    let Some(store) = &state.store else {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "influxdb is not configured",
        );
    };

    let flux = match build_overhead_query(store.bucket(), &params.from, params.to.as_deref()) {
        Ok(query) => query,
        Err(err) => return error_response(StatusCode::BAD_REQUEST, &err.to_string()),
    };

    match store.query_flux(&flux).await {
        Ok(rows) => Json(aggregate_overhead(&rows)).into_response(),
        Err(err) => error_response(
            StatusCode::BAD_GATEWAY,
            &format!("failed to query overhead: {err}"),
        ),
    }
}

fn error_response(status: StatusCode, message: &str) -> Response {
    (status, Json(serde_json::json!({ "error": message }))).into_response()
}

fn row_node_tag(row: &FluxRow) -> Option<&str> {
    row.tags
        .get("node")
        .or_else(|| row.tags.get("node_id"))
        .map(String::as_str)
}

fn aggregate_node_summaries(rows: &[FluxRow]) -> Vec<NodeSummaryResponse> {
    let mut by_node: BTreeMap<String, NodeSummaryResponse> = BTreeMap::new();
    let mut telemetry: BTreeMap<String, Vec<f64>> = BTreeMap::new();

    for row in rows {
        let Some(node_id) = row_node_tag(row) else {
            continue;
        };
        let entry = by_node
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSummaryResponse {
                node_id: node_id.to_owned(),
                status: "inactive".to_owned(),
                last_heartbeat_ms: 0,
                agent_version: String::new(),
                cpu_pct: 0.0,
                ram_used_mb: 0.0,
                ram_used_pct: 0.0,
                throughput_rps: 0.0,
                p95_latency_ms: None,
                error_rate_pct: 0.0,
                telemetry_kbps: 0.0,
            });

        // Las métricas recientes reflejan actividad viva; `node_status` porta su propio `last_heartbeat_ms`.
        if row.measurement != "node_status"
            && let Some(ts_ms) = parse_rfc3339_ms(&row.time)
        {
            entry.last_heartbeat_ms = entry.last_heartbeat_ms.max(ts_ms);
        }

        match (row.measurement.as_str(), row.field.as_str()) {
            ("node_status", "active") => {
                entry.status = if row.value == "1" {
                    "active".to_owned()
                } else {
                    "inactive".to_owned()
                };
            }
            ("node_status", "last_heartbeat_ms") => {
                if let Ok(ms) = row.value.parse::<i64>() {
                    entry.last_heartbeat_ms = entry.last_heartbeat_ms.max(ms);
                }
            }
            ("node_status", "agent_version") => {
                entry.agent_version.clone_from(&row.value);
            }
            ("cpu", "usage_pct") => {
                let is_total = row.tags.get("core").is_none_or(|core| core == "total");
                if is_total && let Ok(v) = row.value.parse::<f64>() {
                    entry.cpu_pct = v;
                }
            }
            ("memory", "ram_used_mb") => {
                if let Ok(v) = row.value.parse::<f64>() {
                    entry.ram_used_mb = v;
                }
            }
            ("memory", "ram_used_pct") => {
                if let Ok(v) = row.value.parse::<f64>() {
                    entry.ram_used_pct = v;
                }
            }
            ("requests", "throughput_rps") => {
                if let Ok(v) = row.value.parse::<f64>() {
                    entry.throughput_rps += v;
                }
            }
            ("requests", "p95_ms") => {
                if let Ok(v) = row.value.parse::<f64>() {
                    entry.p95_latency_ms = Some(entry.p95_latency_ms.map_or(v, |prev| prev.max(v)));
                }
            }
            ("requests", "error_rate_pct") => {
                if let Ok(v) = row.value.parse::<f64>() {
                    entry.error_rate_pct = entry.error_rate_pct.max(v);
                }
            }
            ("agent_overhead", "telemetry_kbps") => {
                if let Ok(v) = row.value.parse::<f64>() {
                    telemetry.entry(node_id.to_owned()).or_default().push(v);
                }
            }
            _ => {}
        }
    }

    for (node_id, values) in &telemetry {
        if let Some(entry) = by_node.get_mut(node_id) {
            entry.telemetry_kbps = mean(values);
        }
    }

    by_node.into_values().collect()
}

fn aggregate_status_events(rows: &[FluxRow]) -> Vec<StatusEventResponse> {
    let mut by_key: BTreeMap<(i64, String), StatusEventResponse> = BTreeMap::new();

    for row in rows {
        let Some(node_id) = row_node_tag(row) else {
            continue;
        };
        let Some(ts_ms) = parse_rfc3339_ms(&row.time) else {
            continue;
        };
        let entry = by_key
            .entry((ts_ms, node_id.to_owned()))
            .or_insert_with(|| StatusEventResponse {
                timestamp_ms: ts_ms,
                node_id: node_id.to_owned(),
                status: "inactive".to_owned(),
                agent_version: String::new(),
            });

        match row.field.as_str() {
            "active" => {
                entry.status = if row.value == "1" {
                    "active".to_owned()
                } else {
                    "inactive".to_owned()
                };
            }
            "agent_version" => {
                entry.agent_version.clone_from(&row.value);
            }
            _ => {}
        }
    }

    // Más recientes primero.
    let mut events: Vec<StatusEventResponse> = by_key.into_values().collect();
    events.sort_by_key(|b| std::cmp::Reverse(b.timestamp_ms));
    events
}

fn aggregate_overhead(rows: &[FluxRow]) -> Vec<NodeOverheadResponse> {
    #[derive(Default)]
    struct Acc {
        cpu: Vec<f64>,
        ram: Vec<f64>,
        bw: Vec<f64>,
    }

    let mut by_node: BTreeMap<String, Acc> = BTreeMap::new();

    for row in rows {
        let Some(node_id) = row_node_tag(row) else {
            continue;
        };
        let Ok(value) = row.value.parse::<f64>() else {
            continue;
        };
        let acc = by_node.entry(node_id.to_owned()).or_default();
        match row.field.as_str() {
            "cpu_pct" => acc.cpu.push(value),
            "rss_mb" => acc.ram.push(value),
            "telemetry_kbps" => acc.bw.push(value),
            _ => {}
        }
    }

    by_node
        .into_iter()
        .map(|(node_id, mut acc)| {
            let samples = acc.cpu.len().max(acc.ram.len()).max(acc.bw.len());
            NodeOverheadResponse {
                node_id,
                cpu_mean_pct: mean(&acc.cpu),
                cpu_p95_pct: p95(&mut acc.cpu),
                ram_mean_mb: mean(&acc.ram),
                ram_p95_mb: p95(&mut acc.ram),
                telemetry_mean_kbps: mean(&acc.bw),
                telemetry_p95_kbps: p95(&mut acc.bw),
                samples,
            }
        })
        .collect()
}

fn mean(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    #[allow(clippy::cast_precision_loss)]
    {
        values.iter().sum::<f64>() / values.len() as f64
    }
}

fn p95(values: &mut [f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_by(f64::total_cmp);
    #[allow(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss
    )]
    let idx = (((values.len() as f64) * 0.95).ceil() as usize)
        .saturating_sub(1)
        .min(values.len() - 1);
    values[idx]
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use http::Request;
    use http_body_util::BodyExt;
    use std::collections::HashMap;
    use tower::ServiceExt;

    struct FakeStore {
        rows: Vec<FluxRow>,
    }

    impl MetricsStore for FakeStore {
        fn query_flux<'a>(
            &'a self,
            flux: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<FluxRow>>> + Send + 'a>> {
            let rows = if flux.contains("node_status") && !flux.contains("memory") {
                self.rows
                    .iter()
                    .filter(|r| r.measurement == "node_status")
                    .cloned()
                    .collect()
            } else {
                self.rows
                    .iter()
                    .filter(|r| r.measurement != "node_status")
                    .cloned()
                    .collect()
            };
            Box::pin(async move { Ok(rows) })
        }

        fn bucket(&self) -> &str {
            "telemetry"
        }
    }

    fn row(measurement: &str, field: &str, value: &str, node: &str) -> FluxRow {
        let mut tags = HashMap::new();
        tags.insert("node".to_owned(), node.to_owned());
        if measurement == "cpu" {
            tags.insert("core".to_owned(), "total".to_owned());
        }
        FluxRow {
            time: "2026-12-02T12:00:00Z".to_owned(),
            measurement: measurement.to_owned(),
            field: field.to_owned(),
            value: value.to_owned(),
            tags,
        }
    }

    #[tokio::test]
    async fn get_nodes_returns_aggregated_summaries_with_real_last_heartbeat() {
        let store = Arc::new(FakeStore {
            rows: vec![
                row("node_status", "active", "1", "nodo-1"),
                row("node_status", "agent_version", "0.1.0", "nodo-1"),
                row("cpu", "usage_pct", "31.5", "nodo-1"),
                row("memory", "ram_used_mb", "1024", "nodo-1"),
                row("memory", "ram_used_pct", "50", "nodo-1"),
            ],
        });

        let app = build_router(Some(store), LiveHub::default());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/nodes")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json[0]["nodeId"], "nodo-1");
        assert_eq!(json[0]["status"], "active");
        assert_eq!(json[0]["cpuPct"], 31.5);
        assert!(json[0]["lastHeartbeatMs"].as_i64().unwrap() > 0);
    }

    #[tokio::test]
    async fn get_node_metrics_rejects_invalid_measurement_and_inverted_range_with_400() {
        let store = Arc::new(FakeStore { rows: vec![] });
        let app = build_router(Some(store), LiveHub::default());

        let resp_var = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/nodes/nodo-1/metrics?var=invalid&from=-5m")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_var.status(), StatusCode::BAD_REQUEST);

        let resp_range = app
            .oneshot(
                Request::builder()
                    .uri("/api/nodes/nodo-1/metrics?var=cpu&from=2026-12-02T12:00:00Z&to=2026-12-02T11:00:00Z")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_range.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn get_events_returns_historical_status_transitions() {
        let store = Arc::new(FakeStore {
            rows: vec![
                row("node_status", "active", "0", "nodo-4"),
                row("node_status", "agent_version", "0.1.0", "nodo-4"),
            ],
        });

        let app = build_router(Some(store), LiveHub::default());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/events?from=-24h")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json[0]["nodeId"], "nodo-4");
        assert_eq!(json[0]["status"], "inactive");
        assert!(json[0]["timestampMs"].as_i64().unwrap() > 0);
    }

    #[test]
    fn node_summary_averages_telemetry_over_the_last_batch() {
        let rows: Vec<FluxRow> = ["8.0", "0.0", "0.0", "0.0", "0.0"]
            .iter()
            .map(|v| row("agent_overhead", "telemetry_kbps", v, "nodo-1"))
            .collect();
        let nodes = aggregate_node_summaries(&rows);
        assert!((nodes[0].telemetry_kbps - 1.6).abs() < 1e-6);
    }

    #[tokio::test]
    async fn get_overhead_returns_mean_and_p95_per_node() {
        let store = Arc::new(FakeStore {
            rows: vec![
                row("agent_overhead", "cpu_pct", "0.5", "nodo-1"),
                row("agent_overhead", "cpu_pct", "1.5", "nodo-1"),
                row("agent_overhead", "rss_mb", "20.0", "nodo-1"),
                row("agent_overhead", "telemetry_kbps", "12.0", "nodo-1"),
            ],
        });

        let app = build_router(Some(store), LiveHub::default());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/overhead?from=-1h")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json[0]["nodeId"], "nodo-1");
        assert_eq!(json[0]["cpuMeanPct"], 1.0);
        assert_eq!(json[0]["cpuP95Pct"], 1.5);
        assert_eq!(json[0]["samples"], 2);
    }

    #[tokio::test]
    async fn ws_live_bridges_grpc_live_feed_and_filters_by_node_id() {
        use crate::ingest::IngestService;
        use crate::live::LiveBroadcaster;
        use crate::queue::IngestQueue;
        use crate::registry::NodeRegistry;
        use futures_util::StreamExt as _;
        use std::time::Duration;
        use telemetry_proto::v1::live_update::Update;
        use telemetry_proto::v1::{LiveCpu, LiveMetrics, LiveUpdate};
        use tokio::net::TcpListener;
        use tokio::time::{sleep, timeout};
        use tokio_stream::wrappers::TcpListenerStream;
        use tonic::transport::Server;

        // 1. Levanta LiveFeedService (gRPC).
        let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grpc_addr = grpc_listener.local_addr().unwrap();
        let (queue, _rx) = IngestQueue::new(4);
        let registry = Arc::new(NodeRegistry::new());
        let broadcaster = LiveBroadcaster::default();
        let service = IngestService::new(queue, registry, None, broadcaster.clone());

        let grpc_task = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(service.into_live_feed_server())
                .serve_with_incoming(TcpListenerStream::new(grpc_listener))
                .await;
        });

        // 2. Levanta LiveHub + servidor HTTP/WS de api-consulta.
        let live_hub = LiveHub::default();
        let sub_task = live_hub.spawn_grpc_subscriber(format!("http://{grpc_addr}"));

        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        let app = build_router(None, live_hub);
        let http_task = tokio::spawn(async move {
            let _ = axum::serve(http_listener, app).await;
        });

        // 3. Conecta cliente WebSocket filtrado a nodo-1.
        let ws_url = format!("ws://{http_addr}/ws/live?node_id=nodo-1");
        let (mut ws_stream, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
        sleep(Duration::from_millis(80)).await;

        // Publica primero nodo-2 (debe filtrarse) y luego nodo-1 (debe llegar).
        broadcaster.publish(LiveUpdate {
            node_id: "nodo-2".into(),
            timestamp_ms: 100,
            update: Some(Update::Metrics(LiveMetrics {
                cpu: Some(LiveCpu {
                    total_pct: 99.0,
                    per_core_pct: vec![99.0],
                }),
                ..Default::default()
            })),
        });
        broadcaster.publish(LiveUpdate {
            node_id: "nodo-1".into(),
            timestamp_ms: 200,
            update: Some(Update::Metrics(LiveMetrics {
                cpu: Some(LiveCpu {
                    total_pct: 22.5,
                    per_core_pct: vec![22.5],
                }),
                ..Default::default()
            })),
        });

        let msg = timeout(Duration::from_secs(2), ws_stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let json: serde_json::Value = serde_json::from_str(&msg.into_text().unwrap()).unwrap();
        assert_eq!(json["nodeId"], "nodo-1");
        assert_eq!(json["timestampMs"], 200);
        assert_eq!(json["metrics"]["cpu"]["totalPct"], 22.5);

        sub_task.abort();
        http_task.abort();
        grpc_task.abort();
    }
}
