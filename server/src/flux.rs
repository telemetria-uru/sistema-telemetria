//! Cliente de consultas Flux hacia InfluxDB 2.x para `api-consulta` (Figura 4.6, issue #27).

use std::collections::HashMap;
use std::env;
use std::fmt::Write as _;

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use http::{Method, Request, header};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;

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

    /// Ejecuta una consulta Flux y devuelve las filas decodificadas.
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

/// Valida que la medición solicitada pertenezca a la Tabla 4.9.
pub fn validate_measurement(raw: &str) -> Result<&'static str> {
    ALLOWED_MEASUREMENTS
        .iter()
        .copied()
        .find(|&allowed| allowed == raw)
        .ok_or_else(|| anyhow::anyhow!("unsupported measurement: {raw}"))
}

/// Valida un límite temporal RFC-3339 o relativo (`-5m`, `-1h`, `-24h`, `now()`).
pub fn validate_time_bound(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 40 {
        bail!("invalid time bound");
    }
    if trimmed == "now()" {
        return Ok("now()".to_owned());
    }
    // Duración relativa de Flux (ej. -5m, -1h, -24h, -30d).
    if let Some(rest) = trimmed.strip_prefix('-')
        && let Some(unit) = rest.chars().last()
        && matches!(unit, 's' | 'm' | 'h' | 'd')
        && rest[..rest.len() - 1].chars().all(|c| c.is_ascii_digit())
        && rest.len() >= 2
    {
        return Ok(trimmed.to_owned());
    }
    // Marca RFC-3339 (solo dígitos y separadores estándar, sin comillas ni saltos de línea).
    if trimmed.len() >= 19
        && trimmed
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'-' | b':' | b'T' | b'Z' | b'.' | b'+'))
    {
        return Ok(format!("time(v: \"{trimmed}\")"));
    }

    bail!("unsupported time bound format: {trimmed}")
}

/// Construye la consulta Flux para obtener el último estado y valores actuales por nodo.
#[must_use]
pub fn build_nodes_query(bucket: &str) -> String {
    format!(
        r#"from(bucket: "{bucket}")
  |> range(start: -24h)
  |> filter(fn: (r) => r._measurement == "node_status" or r._measurement == "cpu" or r._measurement == "memory" or r._measurement == "requests")
  |> last()"#
    )
}

/// Construye la consulta Flux para las series históricas de un nodo y medición.
pub fn build_node_metrics_query(
    bucket: &str,
    node_id: &str,
    measurement: &str,
    from: &str,
    to: Option<&str>,
) -> Result<String> {
    let node_id = validate_node_id(node_id)?;
    let measurement = validate_measurement(measurement)?;
    let start_expr = validate_time_bound(from)?;
    let stop_clause = match to {
        Some(stop) if !stop.trim().is_empty() => format!(", stop: {}", validate_time_bound(stop)?),
        _ => String::new(),
    };

    Ok(format!(
        r#"from(bucket: "{bucket}")
  |> range(start: {start_expr}{stop_clause})
  |> filter(fn: (r) => r._measurement == "{measurement}" and r.node_id == "{node_id}")"#
    ))
}

/// Construye la consulta Flux para las métricas de overhead del agente (variables 12 a 14).
pub fn build_overhead_query(bucket: &str, from: &str, to: Option<&str>) -> Result<String> {
    let start_expr = validate_time_bound(from)?;
    let stop_clause = match to {
        Some(stop) if !stop.trim().is_empty() => format!(", stop: {}", validate_time_bound(stop)?),
        _ => String::new(),
    };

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
    fn validates_inputs_and_blocks_flux_injection() {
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
    }

    #[test]
    fn parses_annotated_flux_csv_with_multiple_tables() {
        let csv = "\
#group,false,false,true,true,false,false,true,true\r\n\
#datatype,string,long,dateTime:RFC3339,dateTime:RFC3339,dateTime:RFC3339,double,string,string\r\n\
#default,_result,,,,,,,\r\n\
,result,table,_start,_stop,_time,_value,_field,_measurement,node_id\r\n\
,,0,2026-12-02T10:00:00Z,2026-12-02T11:00:00Z,2026-12-02T10:05:00Z,34.5,total_pct,cpu,nodo-1\r\n\
\r\n\
,result,table,_start,_stop,_time,_value,_field,_measurement,node_id,mount_point\r\n\
,,1,2026-12-02T10:00:00Z,2026-12-02T11:00:00Z,2026-12-02T10:05:00Z,62.0,used_pct,disk,nodo-1,\"/var/log,1\"\r\n";

        let rows = parse_flux_csv(csv);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].measurement, "cpu");
        assert_eq!(rows[0].field, "total_pct");
        assert_eq!(rows[0].value, "34.5");
        assert_eq!(
            rows[0].tags.get("node_id").map(String::as_str),
            Some("nodo-1")
        );
        assert_eq!(
            rows[1].tags.get("mount_point").map(String::as_str),
            Some("/var/log,1")
        );
    }
}
