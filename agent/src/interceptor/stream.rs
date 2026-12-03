//! Tipos comunes a la reconstrucción TCP y a los decodificadores.

use telemetry_proto::v1::Protocol;

/// Marca de tiempo del paquete según el núcleo, en nanosegundos.
pub type Nanos = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    ToServer,
    ToClient,
}

/// Una petición con su respuesta completa.
#[derive(Debug, Clone, PartialEq)]
pub struct Exchange {
    pub protocol: Protocol,
    /// Llegada del primer byte de la petición.
    pub started: Nanos,
    /// Salida del último byte de la respuesta.
    pub ended: Nanos,
    pub ok: bool,
}

impl Exchange {
    pub fn latency_ms(&self) -> f64 {
        self.ended.saturating_sub(self.started) as f64 / 1e6
    }
}

/// El flujo no corresponde al protocolo esperado: la conexión se deja de analizar.
#[derive(Debug, PartialEq, Eq)]
pub struct ProtocolError;
