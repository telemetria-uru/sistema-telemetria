//! Cliente de consultas Flux hacia InfluxDB 2.x para `api-consulta` (Figura 4.6, Tabla 4.9, issue #27).

use std::collections::HashMap;
use std::env;
use std::fmt::Write as _;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use http::{Method, Request, header};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use tokio::time::timeout;

/// Mediciones válidas según la Tabla 4.9.
const ALLOWED_MEASUREMENTS: &[&str] = &[
    "cpu",
    "load",
    "memory",
    "disk",
    "requests",
    "net",
    "node_status",
    "agent_overhead",
];

/// Tiempo límite por defecto de una consulta Flux hacia InfluxDB.
const DEFAULT_QUERY_TIMEOUT: Duration = Duration::from_secs(10);

/// Configuración de conexión de `FluxQueryClient`.
#[derive(Debug, Clone)]
pub struct FluxConfig {
    pub url: String,
    pub org: String,
    pub bucket: String,
    pub token: String,
}

impl FluxConfig {
    /// Crea una nueva configuración de consultas Flux.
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
        }
    }

    /// Lee la configuración desde `INFLUXDB_URL`, `INFLUXDB_TOKEN`, `INFLUXDB_ORG` e `INFLUXDB_BUCKET`.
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

    /// URL del endpoint Flux `/api/v2/query`.
    #[must_use]
    pub fn query_endpoint(&self) -> String {
        let base = self.url.trim_end_matches('/');
        format!(
            "{base}/api/v2/query?org={}",
            url_encode_component(&self.org)
        )
    }
}

/// Fila decodificada de una respuesta CSV anotada de InfluxDB.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FluxRow {
    pub time: String,
    pub measurement: String,
    pub field: String,
    pub value: String,
    pub tags: HashMap<String, String>,
}

/// Cliente HTTP asíncrono para ejecutar consultas Flux en InfluxDB `:8086`.
#[derive(Debug, Clone)]
pub struct FluxQueryClient {
    config: FluxConfig,
    client: Client<HttpConnector, Full<Bytes>>,
}

impl FluxQueryClient {
    /// Crea un cliente reutilizable de consultas Flux.
    #[must_use]
    pub fn new(config: FluxConfig) -> Self {
        let client = Client::builder(TokioExecutor::new()).build_http();
        Self { config, client }
    }

    /// Nombre del bucket configurado.
    #[must_use]
    pub fn bucket(&self) -> &str {
        &self.config.bucket
    }

    /// Ejecuta una consulta Flux con tiempo límite y devuelve las filas decodificadas.
    pub async fn query(&self, flux: &str) -> Result<Vec<FluxRow>> {
        let endpoint = self.config.query_endpoint();
        let req = Request::builder()
            .method(Method::POST)
            .uri(&endpoint)
            .header(
                header::AUTHORIZATION,
                format!("Token {}", self.config.token),
            )
            .header(header::CONTENT_TYPE, "application/vnd.flux")
            .header(header::ACCEPT, "application/csv")
            .body(Full::new(Bytes::from(flux.to_owned())))
            .context("failed to build Flux HTTP request")?;

        let io_future = async {
            let resp = self
                .client
                .request(req)
                .await
                .context("failed to send Flux query to influxdb")?;
            let status = resp.status();
            let bytes = resp
                .into_body()
                .collect()
                .await
                .context("failed to read Flux response body")?
                .to_bytes();
            Ok::<_, anyhow::Error>((status, bytes))
        };

        let (status, bytes) = timeout(DEFAULT_QUERY_TIMEOUT, io_future)
            .await
            .context("Flux query timed out")??;
        let body = String::from_utf8_lossy(&bytes);

        if !status.is_success() {
            bail!("influxdb Flux query failed with HTTP {status}: {body}");
        }

        Ok(parse_flux_csv(&body))
    }
}

/// Valida que `node_id` solo contenga caracteres permitidos (`[A-Za-z0-9._-]`, máx. 64).
pub fn validate_node_id(raw: &str) -> Result<&str> {
    if raw.is_empty() || raw.len() > 64 {
        bail!("invalid node_id length");
    }
    if !raw
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    {
        bail!("invalid characters in node_id");
    }
    Ok(raw)
}

/// Valida un nombre de campo o etiqueta simple (`[A-Za-z0-9._-]`, máx. 64) contra inyección Flux.
pub fn validate_identifier(raw: &str) -> Result<&str> {
    validate_node_id(raw)
}

/// Valida que la medición solicitada pertenezca a la Tabla 4.9.
pub fn validate_measurement(raw: &str) -> Result<&'static str> {
    ALLOWED_MEASUREMENTS
        .iter()
        .copied()
        .find(|&allowed| allowed == raw)
        .ok_or_else(|| anyhow::anyhow!("unsupported measurement: {raw}"))
}

/// Parsea una marca RFC-3339 básica (`YYYY-MM-DDTHH:MM:SS[.fff][Z|+00:00]`) a milisegundos Unix.
#[must_use]
pub fn parse_rfc3339_ms(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s.len() < 20 {
        return None;
    }
    let bytes = s.as_bytes();
    if bytes.get(4) != Some(&b'-')
        || bytes.get(7) != Some(&b'-')
        || !matches!(bytes.get(10), Some(b'T' | b't'))
        || bytes.get(13) != Some(&b':')
        || bytes.get(16) != Some(&b':')
    {
        return None;
    }

    let year: i64 = s.get(0..4)?.parse().ok()?;
    let month: i64 = s.get(5..7)?.parse().ok()?;
    let day: i64 = s.get(8..10)?.parse().ok()?;
    let hour: i64 = s.get(11..13)?.parse().ok()?;
    let minute: i64 = s.get(14..16)?.parse().ok()?;
    let second: i64 = s.get(17..19)?.parse().ok()?;

    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&minute)
        || !(0..=60).contains(&second)
    {
        return None;
    }

    let mut rest = s.get(19..)?;
    let mut millis: i64 = 0;
    if let Some(after_dot) = rest.strip_prefix('.') {
        let digits_len = after_dot.bytes().take_while(u8::is_ascii_digit).count();
        let frac = &after_dot[..digits_len];
        if !frac.is_empty() {
            let mut padded = frac.chars().take(3).collect::<String>();
            while padded.len() < 3 {
                padded.push('0');
            }
            millis = padded.parse().ok()?;
        }
        rest = &after_dot[digits_len..];
    }

    let tz_offset_secs: i64 = if rest == "Z" || rest == "z" {
        0
    } else if (rest.starts_with('+') || rest.starts_with('-')) && rest.len() == 6 {
        let sign = if rest.starts_with('-') { -1 } else { 1 };
        let tz_h: i64 = rest.get(1..3)?.parse().ok()?;
        let tz_m: i64 = rest.get(4..6)?.parse().ok()?;
        sign * (tz_h * 3600 + tz_m * 60)
    } else {
        return None;
    };

    // Algoritmo civil de Howard Hinnant para días desde 1970-01-01.
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * m + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;

    let secs = days * 86_400 + hour * 3600 + minute * 60 + second - tz_offset_secs;
    Some(secs * 1000 + millis)
}

fn resolve_bound_ms(raw: &str, now_ms: i64) -> Result<(String, i64)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 40 {
        bail!("invalid time bound");
    }
    if trimmed == "now()" {
        return Ok(("now()".to_owned(), now_ms));
    }
    if let Some(rest) = trimmed.strip_prefix('-')
        && let Some(unit) = rest.chars().last()
        && matches!(unit, 's' | 'm' | 'h' | 'd')
        && rest.len() >= 2
        && let Ok(amount) = rest[..rest.len() - 1].parse::<i64>()
    {
        let mult_ms = match unit {
            's' => 1_000,
            'm' => 60_000,
            'h' => 3_600_000,
            'd' => 86_400_000,
            _ => unreachable!(),
        };
        return Ok((trimmed.to_owned(), now_ms.saturating_sub(amount * mult_ms)));
    }
    if let Some(ms) = parse_rfc3339_ms(trimmed)
        && trimmed
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'-' | b':' | b'T' | b'Z' | b'.' | b'+'))
    {
        return Ok((format!("time(v: \"{trimmed}\")"), ms));
    }

    bail!("unsupported time bound format: {trimmed}")
}

/// Valida un límite temporal RFC-3339 o relativo (`-5m`, `-1h`, `-24h`, `now()`).
pub fn validate_time_bound(raw: &str) -> Result<String> {
    let now_ms = current_unix_ms();
    resolve_bound_ms(raw, now_ms).map(|(expr, _)| expr)
}

/// Valida el rango `[from, to]` asegurando que `from < to` y devuelve `(start_expr, stop_clause, span_secs)`.
pub fn validate_time_range(from: &str, to: Option<&str>) -> Result<(String, String, i64)> {
    let now_ms = current_unix_ms();
    let (start_expr, start_ms) = resolve_bound_ms(from, now_ms)?;
    let (stop_clause, stop_ms) = match to {
        Some(stop) if !stop.trim().is_empty() => {
            let (expr, ms) = resolve_bound_ms(stop, now_ms)?;
            (format!(", stop: {expr}"), ms)
        }
        _ => (String::new(), now_ms),
    };

    if start_ms >= stop_ms {
        bail!("time range invalid: `from` must be earlier than `to`");
    }

    let span_secs = (stop_ms - start_ms) / 1000;
    Ok((start_expr, stop_clause, span_secs))
}

/// Elige el paso de `aggregateWindow` para mantener las series entre ~300 y 500 puntos.
#[must_use]
pub fn aggregate_window_step(span_secs: i64) -> Option<&'static str> {
    if span_secs <= 600 {
        None
    } else if span_secs <= 3_600 {
        Some("10s")
    } else if span_secs <= 21_600 {
        Some("1m")
    } else if span_secs <= 86_400 {
        Some("4m")
    } else if span_secs <= 604_800 {
        Some("30m")
    } else {
        Some("2h")
    }
}

/// Consulta Flux para el estado actual de los nodos en toda la retención de 30 días.
#[must_use]
pub fn build_nodes_status_query(bucket: &str) -> String {
    format!(
        r#"from(bucket: "{bucket}")
  |> range(start: -30d)
  |> filter(fn: (r) => r._measurement == "node_status")
  |> last()"#
    )
}

/// Consulta Flux para los valores actuales recientes (últimos 5 min) de cada nodo.
/// Evita que un `p95_ms` de hace horas aparezca como valor actual.
/// De `telemetry_kbps` trae las 5 últimas muestras (un lote): solo una de ellas contiene el envío.
#[must_use]
pub fn build_nodes_recent_metrics_query(bucket: &str) -> String {
    format!(
        r#"current = from(bucket: "{bucket}")
  |> range(start: -5m)
  |> filter(fn: (r) => (r._measurement == "cpu" and r.core == "total") or r._measurement == "memory" or r._measurement == "requests")
  |> last()
telemetry = from(bucket: "{bucket}")
  |> range(start: -5m)
  |> filter(fn: (r) => r._measurement == "agent_overhead" and r._field == "telemetry_kbps")
  |> tail(n: 5)
union(tables: [current, telemetry])"#
    )
}

/// Consulta Flux del historial de cambios de estado `node_status` en el rango indicado (Figura 4.13).
pub fn build_status_events_query(bucket: &str, from: &str, to: Option<&str>) -> Result<String> {
    let (start_expr, stop_clause, _) = validate_time_range(from, to)?;
    Ok(format!(
        r#"from(bucket: "{bucket}")
  |> range(start: {start_expr}{stop_clause})
  |> filter(fn: (r) => r._measurement == "node_status" and (r._field == "active" or r._field == "agent_version"))"#
    ))
}

/// Consulta Flux para las series históricas de un nodo y medición con resumen automático
/// (`aggregateWindow`) y filtros opcionales por `field` y `core` (Tabla 4.9).
pub fn build_node_metrics_query(
    bucket: &str,
    node_id: &str,
    measurement: &str,
    from: &str,
    to: Option<&str>,
    field: Option<&str>,
    core: Option<&str>,
) -> Result<String> {
    let node_id = validate_node_id(node_id)?;
    let measurement = validate_measurement(measurement)?;
    let (start_expr, stop_clause, span_secs) = validate_time_range(from, to)?;

    let mut extra_filters = String::new();
    if let Some(f) = field.filter(|v| !v.trim().is_empty()) {
        let f = validate_identifier(f)?;
        let _ = write!(extra_filters, " and r._field == \"{f}\"");
    }
    if let Some(c) = core.filter(|v| !v.trim().is_empty()) {
        let c = validate_identifier(c)?;
        let _ = write!(extra_filters, " and r.core == \"{c}\"");
    }

    // No se agrega `node_status` porque son eventos discretos de transición.
    let window_pipe = if measurement != "node_status" {
        match aggregate_window_step(span_secs) {
            Some(every) => {
                format!("\n  |> aggregateWindow(every: {every}, fn: mean, createEmpty: false)")
            }
            None => String::new(),
        }
    } else {
        String::new()
    };

    Ok(format!(
        r#"from(bucket: "{bucket}")
  |> range(start: {start_expr}{stop_clause})
  |> filter(fn: (r) => r._measurement == "{measurement}" and r.node == "{node_id}"{extra_filters}){window_pipe}"#
    ))
}

/// Consulta Flux para obtener el último `node_status` anterior al inicio de la ventana (`from`),
/// de modo que el gráfico de estado de la Figura 4.14 no quede vacío si el nodo no cambió.
pub fn build_prior_node_status_query(bucket: &str, node_id: &str, from: &str) -> Result<String> {
    let node_id = validate_node_id(node_id)?;
    let start_expr = validate_time_bound(from)?;
    Ok(format!(
        r#"from(bucket: "{bucket}")
  |> range(start: -30d, stop: {start_expr})
  |> filter(fn: (r) => r._measurement == "node_status" and r.node == "{node_id}" and r._field == "active")
  |> last()"#
    ))
}

/// Construye la consulta Flux para las métricas de overhead del agente (variables 12 a 14).
pub fn build_overhead_query(bucket: &str, from: &str, to: Option<&str>) -> Result<String> {
    let (start_expr, stop_clause, _) = validate_time_range(from, to)?;
    Ok(format!(
        r#"from(bucket: "{bucket}")
  |> range(start: {start_expr}{stop_clause})
  |> filter(fn: (r) => r._measurement == "agent_overhead")"#
    ))
}

/// Decodifica la respuesta CSV anotada de InfluxDB en una lista plana de `FluxRow`.
#[must_use]
pub fn parse_flux_csv(csv_text: &str) -> Vec<FluxRow> {
    let mut rows = Vec::new();
    let mut headers: Option<Vec<String>> = None;

    for raw_line in csv_text.lines() {
        let line = raw_line.trim_end_matches('\r');
        if line.is_empty() {
            headers = None;
            continue;
        }
        if line.starts_with('#') {
            continue;
        }

        let cols = split_csv_line(line);
        let Some(current_headers) = &headers else {
            headers = Some(cols);
            continue;
        };

        let mut time = String::new();
        let mut measurement = String::new();
        let mut field = String::new();
        let mut value = String::new();
        let mut tags = HashMap::new();

        for (header_name, col_val) in current_headers.iter().zip(cols) {
            match header_name.as_str() {
                "" | "result" | "table" | "_start" | "_stop" => {}
                "_time" => time = col_val,
                "_measurement" => measurement = col_val,
                "_field" => field = col_val,
                "_value" => value = col_val,
                other => {
                    if !col_val.is_empty() {
                        tags.insert(other.to_owned(), col_val);
                    }
                }
            }
        }

        if !measurement.is_empty() && !field.is_empty() {
            rows.push(FluxRow {
                time,
                measurement,
                field,
                value,
                tags,
            });
        }
    }

    rows
}

fn current_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn split_csv_line(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut chars = line.chars().peekable();
    let mut in_quotes = false;

    while let Some(ch) = chars.next() {
        if in_quotes {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    let _ = chars.next();
                    current.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                current.push(ch);
            }
        } else {
            match ch {
                ',' => {
                    fields.push(std::mem::take(&mut current));
                }
                '"' => in_quotes = true,
                _ => current.push(ch),
            }
        }
    }
    fields.push(current);
    fields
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

    #[test]
    fn validates_inputs_ranges_and_blocks_flux_injection() {
        assert!(validate_node_id("nodo-1").is_ok());
        assert!(validate_node_id("nodo-1\" |> drop()").is_err());
        assert!(validate_measurement("cpu").is_ok());
        assert!(validate_measurement("unknown").is_err());
        assert_eq!(validate_time_bound("-5m").unwrap(), "-5m");
        assert_eq!(
            validate_time_bound("2026-12-02T10:00:00Z").unwrap(),
            "time(v: \"2026-12-02T10:00:00Z\")"
        );
        assert!(validate_time_bound("-5m) |> drop(").is_err());

        // `from` posterior a `to` debe rechazarse.
        assert!(validate_time_range("2026-12-02T12:00:00Z", Some("2026-12-02T11:00:00Z")).is_err());
        assert!(validate_time_range("2026-12-02T10:00:00Z", Some("2026-12-02T11:00:00Z")).is_ok());
    }

    #[test]
    fn parses_rfc3339_timestamps_to_epoch_ms() {
        assert_eq!(parse_rfc3339_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_rfc3339_ms("1970-01-01T00:00:01.250Z"), Some(1_250));
        assert_eq!(
            parse_rfc3339_ms("2026-12-02T10:00:00Z"),
            Some(1_796_205_600_000)
        );
    }

    #[test]
    fn builds_downsampled_query_with_table_4_9_tags_and_optional_field() {
        let q_24h = build_node_metrics_query(
            "telemetry",
            "nodo-1",
            "cpu",
            "-24h",
            None,
            Some("usage_pct"),
            Some("total"),
        )
        .unwrap();
        assert!(q_24h.contains("r.node == \"nodo-1\""));
        assert!(q_24h.contains("r._field == \"usage_pct\""));
        assert!(q_24h.contains("r.core == \"total\""));
        assert!(q_24h.contains("aggregateWindow(every: 4m, fn: mean, createEmpty: false)"));

        // Ventana de 5 min no agrega puntos innecesariamente.
        let q_5m = build_node_metrics_query("telemetry", "nodo-1", "cpu", "-5m", None, None, None)
            .unwrap();
        assert!(!q_5m.contains("aggregateWindow"));
    }

    #[test]
    fn parses_annotated_flux_csv_with_multiple_tables() {
        let csv = "\
#group,false,false,true,true,false,false,true,true\r\n\
#datatype,string,long,dateTime:RFC3339,dateTime:RFC3339,dateTime:RFC3339,double,string,string\r\n\
#default,_result,,,,,,,\r\n\
,result,table,_start,_stop,_time,_value,_field,_measurement,node,core\r\n\
,,0,2026-12-02T10:00:00Z,2026-12-02T11:00:00Z,2026-12-02T10:05:00Z,34.5,usage_pct,cpu,nodo-1,total\r\n\
\r\n\
,result,table,_start,_stop,_time,_value,_field,_measurement,node,mount\r\n\
,,1,2026-12-02T10:00:00Z,2026-12-02T11:00:00Z,2026-12-02T10:05:00Z,62.0,used_pct,disk,nodo-1,\"/var/log,1\"\r\n";

        let rows = parse_flux_csv(csv);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].measurement, "cpu");
        assert_eq!(rows[0].field, "usage_pct");
        assert_eq!(rows[0].value, "34.5");
        assert_eq!(rows[0].tags.get("node").map(String::as_str), Some("nodo-1"));
        assert_eq!(
            rows[1].tags.get("mount").map(String::as_str),
            Some("/var/log,1")
        );
    }
}
