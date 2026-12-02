//! Modelo interno de puntos de series temporales para InfluxDB (Tabla 4.9).

/// Valor tipado de un campo de InfluxDB.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldValue {
    Float(f64),
    Uint(u64),
    Int(i64),
    Text(String),
}

/// Punto listo para serializarse al protocolo de líneas de InfluxDB en `InfluxWriter` (#24).
#[derive(Debug, Clone, PartialEq)]
pub struct MetricPoint {
    pub measurement: &'static str,
    pub tags: Vec<(String, String)>,
    pub fields: Vec<(String, FieldValue)>,
    pub timestamp_ms: i64,
}

impl MetricPoint {
    /// Crea un punto asociado a una medición, un nodo y una marca de tiempo en milisegundos.
    #[must_use]
    pub fn new(measurement: &'static str, node_id: &str, timestamp_ms: i64) -> Self {
        Self {
            measurement,
            tags: vec![("node_id".to_owned(), node_id.to_owned())],
            fields: Vec::new(),
            timestamp_ms,
        }
    }

    /// Añade una etiqueta adicional (por ejemplo `iface`, `mount_point` o `protocol`).
    #[must_use]
    pub fn with_tag(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.tags.push((key.into(), value.into()));
        self
    }

    /// Añade un campo numérico flotante.
    #[must_use]
    pub fn with_f64(mut self, key: impl Into<String>, value: f64) -> Self {
        self.fields.push((key.into(), FieldValue::Float(value)));
        self
    }

    /// Añade un campo entero sin signo.
    #[must_use]
    pub fn with_u64(mut self, key: impl Into<String>, value: u64) -> Self {
        self.fields.push((key.into(), FieldValue::Uint(value)));
        self
    }

    /// Añade un campo de texto.
    #[must_use]
    pub fn with_text(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.fields
            .push((key.into(), FieldValue::Text(value.into())));
        self
    }
}
