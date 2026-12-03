//! Escritor asíncrono hacia InfluxDB 2.x usando el protocolo de líneas (Figuras 4.6 y 4.12,
//! Tabla 4.9, issue #24).

use std::env;
use std::fmt::Write as _;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use http::{Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tracing::{debug, error, info, warn};

use crate::point::{FieldValue, MetricPoint};

/// Umbral máximo de puntos acumulados antes de forzar un volcado (Tabla 4.9 / Figura 4.12).
pub const DEFAULT_MAX_POINTS: usize = 5_000;
/// Periodo máximo entre volcados a InfluxDB.
pub const DEFAULT_FLUSH_EVERY: Duration = Duration::from_secs(1);
/// Retención estándar del bucket en segundos (30 días, Tabla 4.9).
pub const DEFAULT_RETENTION_SECONDS: u64 = 30 * 24 * 60 * 60;
/// Tiempo límite por defecto de cada petición HTTP hacia InfluxDB.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// Número de reintentos inmediatos antes de ceder al siguiente ciclo o esperar contrapresión.
const DEFAULT_MAX_RETRIES: usize = 3;
/// Espera base y máxima del backoff exponencial entre reintentos.
const DEFAULT_RETRY_BACKOFF: Duration = Duration::from_millis(200);
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(5);
/// Capacidad del canal interno de envío hacia la tarea de escritura.
const WRITER_CHANNEL_CAPACITY: usize = 256;

/// Clasificación del resultado de un intento de escritura HTTP hacia InfluxDB.
#[derive(Debug)]
enum WriteOutcome {
    /// Escritura aceptada (HTTP 2xx): se puede vaciar el búfer.
    Success,
    /// Fallo transitorio (red, timeout, 5xx, 429, 401/403): conservar el búfer y reintentar.
    Retryable(String),
    /// Fallo permanente de datos (400, 422, etc.): registrar y descartar el lote rechazado.
    Permanent(String),
}

/// Configuración de conexión y volcado de `InfluxWriter`.
#[derive(Debug, Clone)]
pub struct InfluxConfig {
    pub url: String,
    pub org: String,
    pub bucket: String,
    pub token: String,
    pub max_points: usize,
    pub flush_every: Duration,
    pub max_retries: usize,
    pub retry_backoff: Duration,
    pub request_timeout: Duration,
}

impl InfluxConfig {
    /// Crea una configuración con los valores de diseño de la Tabla 4.9.
    #[must_use]
    pub fn new(
        url: impl Into<String>,
        org: impl Into<String>,
        bucket: impl Into<String>,
        token: impl Into<String>,
    ) -> Self {
        Self {
            url: url.into(),
            org: org.into(),
            bucket: bucket.into(),
            token: token.into(),
            max_points: DEFAULT_MAX_POINTS,
            flush_every: DEFAULT_FLUSH_EVERY,
            max_retries: DEFAULT_MAX_RETRIES,
            retry_backoff: DEFAULT_RETRY_BACKOFF,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
        }
    }

    /// Construye la configuración desde variables de entorno (`INFLUXDB_URL`, `INFLUXDB_TOKEN`,
    /// `INFLUXDB_ORG`, `INFLUXDB_BUCKET`). Devuelve `None` si falta URL o token.
    #[must_use]
    pub fn from_env() -> Option<Self> {
        let url = env::var("INFLUXDB_URL").ok().filter(|v| !v.is_empty())?;
        let token = env::var("INFLUXDB_TOKEN").ok().filter(|v| !v.is_empty())?;
        let org = env::var("INFLUXDB_ORG")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "telemetria-uru".to_owned());
        let bucket = env::var("INFLUXDB_BUCKET")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "telemetry".to_owned());

        Some(Self::new(url, org, bucket, token))
    }

    /// URL del endpoint de escritura de InfluxDB v2 con precisión en milisegundos.
    #[must_use]
    pub fn write_endpoint(&self) -> String {
        let base = self.url.trim_end_matches('/');
        format!(
            "{base}/api/v2/write?org={}&bucket={}&precision=ms",
            url_encode_component(&self.org),
            url_encode_component(&self.bucket),
        )
    }
}

/// Extremo productor de `InfluxWriter` (clonable y seguro entre tareas).
#[derive(Debug, Clone)]
pub struct InfluxWriter {
    tx: mpsc::Sender<Vec<MetricPoint>>,
}

impl InfluxWriter {
    /// Inicia la tarea asíncrona de volcado periódico y devuelve el manejador y su `JoinHandle`.
    #[must_use]
    pub fn spawn(config: InfluxConfig) -> (Self, JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(WRITER_CHANNEL_CAPACITY);
        let handle = tokio::spawn(run_writer_loop(config, rx));
        (Self { tx }, handle)
    }

    /// Encola puntos para escribirse en el siguiente volcado por tamaño o por temporizador.
    pub async fn write(&self, points: Vec<MetricPoint>) -> Result<()> {
        if points.is_empty() {
            return Ok(());
        }
        self.tx
            .send(points)
            .await
            .map_err(|_| anyhow::anyhow!("influx writer task has stopped"))
    }
}

async fn run_writer_loop(config: InfluxConfig, mut rx: mpsc::Receiver<Vec<MetricPoint>>) {
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();
    let endpoint = config.write_endpoint();
    let max_points = config.max_points.max(1);
    let mut buffer: Vec<MetricPoint> = Vec::with_capacity(max_points.min(1024));

    let mut ticker = interval(config.flush_every);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticker.tick().await;

    info!(
        endpoint = %endpoint,
        max_points,
        flush_every_ms = config.flush_every.as_millis(),
        request_timeout_ms = config.request_timeout.as_millis(),
        "influx writer started"
    );

    loop {
        // Si el búfer está lleno por caída prolongada de InfluxDB, dejamos de leer del canal
        // para propagar la contrapresión hasta IngestQueue y el agente (Figura 4.12) sin perder datos.
        if buffer.len() >= max_points {
            flush_with_retry(&client, &endpoint, &config, &mut buffer).await;
            if buffer.len() >= max_points {
                sleep(config.retry_backoff.min(MAX_RETRY_BACKOFF)).await;
                continue;
            }
        }

        tokio::select! {
            maybe_points = rx.recv() => {
                match maybe_points {
                    Some(mut points) => {
                        buffer.append(&mut points);
                        if buffer.len() >= max_points {
                            flush_with_retry(&client, &endpoint, &config, &mut buffer).await;
                        }
                    }
                    None => {
                        // Cierre ordenado: intenta vaciar los puntos restantes antes de terminar.
                        if !buffer.is_empty() {
                            flush_with_retry(&client, &endpoint, &config, &mut buffer).await;
                        }
                        break;
                    }
                }
            }
            _ = ticker.tick() => {
                if !buffer.is_empty() {
                    flush_with_retry(&client, &endpoint, &config, &mut buffer).await;
                }
            }
        }
    }

    info!("influx writer stopped");
}

async fn flush_with_retry(
    client: &Client<HttpConnector, Full<Bytes>>,
    endpoint: &str,
    config: &InfluxConfig,
    buffer: &mut Vec<MetricPoint>,
) {
    let payload = encode_line_protocol(buffer);
    if payload.is_empty() {
        buffer.clear();
        return;
    }

    let point_count = buffer.len();
    let attempts = config.max_retries.saturating_add(1);
    let mut backoff = config.retry_backoff;

    for attempt in 1..=attempts {
        match post_line_protocol(
            client,
            endpoint,
            &config.token,
            payload.clone(),
            config.request_timeout,
        )
        .await
        {
            WriteOutcome::Success => {
                debug!(points = point_count, "flushed points to influxdb");
                buffer.clear();
                return;
            }
            WriteOutcome::Permanent(reason) => {
                error!(
                    points = point_count,
                    reason = %reason,
                    "influxdb rejected batch with non-retryable error; dropping rejected batch"
                );
                buffer.clear();
                return;
            }
            WriteOutcome::Retryable(reason) => {
                warn!(
                    attempt,
                    max_attempts = attempts,
                    points = point_count,
                    error = %reason,
                    "influxdb transient write failure"
                );
                if attempt < attempts {
                    sleep(backoff).await;
                    backoff = backoff.saturating_mul(2).min(MAX_RETRY_BACKOFF);
                }
            }
        }
    }
    // Conserva el búfer intacto para reintentar en el siguiente ciclo y aplicar contrapresión.
}

fn is_retryable_status(status: StatusCode) -> bool {
    status.is_server_error()
        || status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::UNAUTHORIZED
        || status == StatusCode::FORBIDDEN
}

async fn post_line_protocol(
    client: &Client<HttpConnector, Full<Bytes>>,
    endpoint: &str,
    token: &str,
    payload: String,
    request_timeout: Duration,
) -> WriteOutcome {
    let req = match Request::builder()
        .method(Method::POST)
        .uri(endpoint)
        .header(header::AUTHORIZATION, format!("Token {token}"))
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Full::new(Bytes::from(payload)))
        .context("failed to build influxdb HTTP request")
    {
        Ok(req) => req,
        Err(err) => return WriteOutcome::Permanent(err.to_string()),
    };

    let io_future = async {
        let resp = client
            .request(req)
            .await
            .context("failed to send HTTP request to influxdb")?;
        let status = resp.status();
        let body = resp
            .into_body()
            .collect()
            .await
            .map(|collected| String::from_utf8_lossy(&collected.to_bytes()).into_owned())
            .unwrap_or_default();
        Ok::<(StatusCode, String), anyhow::Error>((status, body))
    };

    match timeout(request_timeout, io_future).await {
        Err(_) => WriteOutcome::Retryable(format!(
            "HTTP request timed out after {} ms",
            request_timeout.as_millis()
        )),
        Ok(Err(err)) => WriteOutcome::Retryable(err.to_string()),
        Ok(Ok((status, _))) if status.is_success() => WriteOutcome::Success,
        Ok(Ok((status, body))) if is_retryable_status(status) => {
            WriteOutcome::Retryable(format!("HTTP {status}: {body}"))
        }
        Ok(Ok((status, body))) => WriteOutcome::Permanent(format!("HTTP {status}: {body}")),
    }
}

/// Serializa un conjunto de `MetricPoint` al protocolo de líneas de InfluxDB.
#[must_use]
pub fn encode_line_protocol(points: &[MetricPoint]) -> String {
    let mut out = String::new();
    for point in points {
        if let Some(line) = encode_point(point) {
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str(&line);
        }
    }
    out
}

fn encode_point(point: &MetricPoint) -> Option<String> {
    let mut fields_str = String::new();
    for (key, value) in &point.fields {
        let formatted = match value {
            FieldValue::Float(v) => {
                if !v.is_finite() {
                    continue;
                }
                format!("{v}")
            }
            FieldValue::Uint(v) => format!("{v}u"),
            FieldValue::Int(v) => format!("{v}i"),
            FieldValue::Text(s) => format!("\"{}\"", escape_field_string(s)),
        };

        if !fields_str.is_empty() {
            fields_str.push(',');
        }
        let _ = write!(fields_str, "{}={formatted}", escape_tag_or_field_key(key));
    }

    if fields_str.is_empty() {
        return None;
    }

    let mut line = escape_measurement(point.measurement);
    for (k, v) in &point.tags {
        if v.is_empty() {
            continue;
        }
        let _ = write!(
            line,
            ",{}={}",
            escape_tag_or_field_key(k),
            escape_tag_or_field_key(v)
        );
    }

    let _ = write!(line, " {fields_str} {}", point.timestamp_ms);
    Some(line)
}

fn escape_measurement(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            ',' | ' ' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

fn escape_tag_or_field_key(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            ',' | '=' | ' ' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

fn escape_field_string(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '"' | '\\' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

fn url_encode_component(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(char::from(byte));
            }
            _ => {
                let _ = write!(out, "%{byte:02X}");
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn encodes_line_protocol_with_all_field_types_and_escaping() {
        let points = vec![
            MetricPoint::new("cpu", "node-1", 1_700_000_000_000)
                .with_tag("core", "total")
                .with_f64("usage_pct", 42.5)
                .with_u64("cores", 4),
            MetricPoint::new("disk", "node 1", 1_700_000_001_000)
                .with_tag("mount", "/var/log,data")
                .with_f64("used_pct", 61.25)
                .with_text("status", "ok \"ready\""),
        ];

        let encoded = encode_line_protocol(&points);
        let lines: Vec<&str> = encoded.lines().collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(
            lines[0],
            "cpu,node=node-1,core=total usage_pct=42.5,cores=4u 1700000000000"
        );
        assert_eq!(
            lines[1],
            r#"disk,node=node\ 1,mount=/var/log\,data used_pct=61.25,status="ok \"ready\"" 1700000001000"#
        );
    }

    async fn spawn_mock_influx(
        responses: Vec<&'static str>,
    ) -> (String, Arc<Mutex<Vec<String>>>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let received = Arc::new(Mutex::new(Vec::new()));
        let received_clone = Arc::clone(&received);

        let handle = tokio::spawn(async move {
            for response in responses {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap();
                let req_text = String::from_utf8_lossy(&buf[..n]).into_owned();
                received_clone.lock().unwrap().push(req_text);
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });

        (format!("http://{addr}"), received, handle)
    }

    #[tokio::test]
    async fn flushes_on_max_points_and_retries_transient_503() {
        let responses = vec![
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy",
            "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        ];
        let (url, received, mock_handle) = spawn_mock_influx(responses).await;

        let mut cfg = InfluxConfig::new(url, "telemetria-uru", "telemetry", "test-token");
        cfg.max_points = 2;
        cfg.flush_every = Duration::from_secs(60);
        cfg.max_retries = 2;
        cfg.retry_backoff = Duration::from_millis(20);

        let (writer, writer_handle) = InfluxWriter::spawn(cfg);
        writer
            .write(vec![
                MetricPoint::new("cpu", "node-1", 1_000)
                    .with_tag("core", "total")
                    .with_f64("usage_pct", 10.0),
                MetricPoint::new("cpu", "node-1", 2_000)
                    .with_tag("core", "total")
                    .with_f64("usage_pct", 20.0),
            ])
            .await
            .unwrap();
        drop(writer);

        writer_handle.await.unwrap();
        mock_handle.await.unwrap();

        let requests = received.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].starts_with(
            "POST /api/v2/write?org=telemetria-uru&bucket=telemetry&precision=ms HTTP/1.1"
        ));
        assert!(
            requests[0]
                .to_ascii_lowercase()
                .contains("authorization: token test-token")
        );
        assert!(requests[1].contains("cpu,node=node-1,core=total usage_pct=10 1000"));
        assert!(requests[1].contains("cpu,node=node-1,core=total usage_pct=20 2000"));
    }

    #[tokio::test]
    async fn does_not_retry_permanent_400_and_continues_writing_next_batch() {
        let responses = vec![
            "HTTP/1.1 400 Bad Request\r\nContent-Length: 3\r\nConnection: close\r\n\r\nbad",
            "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        ];
        let (url, received, mock_handle) = spawn_mock_influx(responses).await;

        let mut cfg = InfluxConfig::new(url, "telemetria-uru", "telemetry", "test-token");
        cfg.max_points = 1;
        cfg.flush_every = Duration::from_secs(60);
        cfg.max_retries = 3;
        cfg.retry_backoff = Duration::from_millis(10);

        let (writer, writer_handle) = InfluxWriter::spawn(cfg);
        writer
            .write(vec![
                MetricPoint::new("cpu", "node-1", 1_000)
                    .with_tag("core", "total")
                    .with_f64("usage_pct", 10.0),
            ])
            .await
            .unwrap();
        writer
            .write(vec![
                MetricPoint::new("cpu", "node-1", 2_000)
                    .with_tag("core", "total")
                    .with_f64("usage_pct", 20.0),
            ])
            .await
            .unwrap();
        drop(writer);

        writer_handle.await.unwrap();
        mock_handle.await.unwrap();

        // Exactamente 2 peticiones (el 400 no se reintentó y no bloqueó el segundo lote).
        let requests = received.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[1].contains("usage_pct=20 2000"));
    }

    #[tokio::test]
    async fn retries_after_http_timeout_and_preserves_buffer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let received = Arc::new(Mutex::new(Vec::new()));
        let received_clone = Arc::clone(&received);

        let mock_handle = tokio::spawn(async move {
            // Primer intento: acepta la conexión y no responde (provoca timeout).
            let (_stalled_socket, _) = listener.accept().await.unwrap();
            sleep(Duration::from_millis(120)).await;

            // Segundo intento: responde 204 OK.
            let (mut ok_socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = ok_socket.read(&mut buf).await.unwrap();
            received_clone
                .lock()
                .unwrap()
                .push(String::from_utf8_lossy(&buf[..n]).into_owned());
            ok_socket
                .write_all(
                    b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        });

        let mut cfg = InfluxConfig::new(
            format!("http://{addr}"),
            "telemetria-uru",
            "telemetry",
            "test-token",
        );
        cfg.max_points = 1;
        cfg.flush_every = Duration::from_secs(60);
        cfg.max_retries = 2;
        cfg.retry_backoff = Duration::from_millis(20);
        cfg.request_timeout = Duration::from_millis(50);

        let (writer, writer_handle) = InfluxWriter::spawn(cfg);
        writer
            .write(vec![
                MetricPoint::new("cpu", "node-1", 3_000)
                    .with_tag("core", "total")
                    .with_f64("usage_pct", 33.0),
            ])
            .await
            .unwrap();
        drop(writer);

        writer_handle.await.unwrap();
        mock_handle.await.unwrap();

        let reqs = received.lock().unwrap();
        assert_eq!(reqs.len(), 1);
        assert!(reqs[0].contains("usage_pct=33 3000"));
    }
}
