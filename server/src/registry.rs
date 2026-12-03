//! Registro en memoria del estado actual de los nodos (Figuras 4.6 y 4.12).

use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Instant;

/// Estado operativo de un nodo monitoreado (variable 11).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeStatus {
    Active,
    Inactive,
}

/// Instantánea del estado conocido de un nodo en `ingesta-grpc`.
#[derive(Debug, Clone)]
pub struct NodeState {
    pub node_id: String,
    pub last_seen: Instant,
    pub last_heartbeat_ms: i64,
    pub status: NodeStatus,
    pub last_batch_seq: u64,
    pub agent_version: String,
}

/// Mapa concurrente del estado de todos los nodos registrados.
#[derive(Debug, Default)]
pub struct NodeRegistry {
    nodes: RwLock<HashMap<String, NodeState>>,
}

impl NodeRegistry {
    /// Crea un registro vacío.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Actualiza la última actividad y secuencia de lote de un nodo al recibir `StreamMetrics`.
    pub fn touch(&self, node_id: &str, batch_seq: u64) {
        let now = Instant::now();
        let mut guard = self.nodes.write().unwrap_or_else(|e| e.into_inner());
        guard
            .entry(node_id.to_owned())
            .and_modify(|state| {
                state.last_seen = now;
                state.last_batch_seq = batch_seq;
            })
            .or_insert_with(|| NodeState {
                node_id: node_id.to_owned(),
                last_seen: now,
                last_heartbeat_ms: 0,
                // Solo record_heartbeat decide la transición a Active para no omitir el evento inicial.
                status: NodeStatus::Inactive,
                last_batch_seq: batch_seq,
                agent_version: String::new(),
            });
    }

    /// Registra un latido de `node_id`. Devuelve `(cambio_a_activo, estado_actual)`.
    pub fn record_heartbeat(
        &self,
        node_id: &str,
        agent_version: &str,
        heartbeat_ms: i64,
    ) -> (bool, NodeState) {
        let now = Instant::now();
        let mut guard = self.nodes.write().unwrap_or_else(|e| e.into_inner());
        let mut became_active = false;

        let state = guard
            .entry(node_id.to_owned())
            .and_modify(|existing| {
                if existing.status != NodeStatus::Active {
                    existing.status = NodeStatus::Active;
                    became_active = true;
                }
                existing.last_seen = now;
                existing.last_heartbeat_ms = heartbeat_ms;
                if !agent_version.is_empty() {
                    existing.agent_version = agent_version.to_owned();
                }
            })
            .or_insert_with(|| {
                became_active = true;
                NodeState {
                    node_id: node_id.to_owned(),
                    last_seen: now,
                    last_heartbeat_ms: heartbeat_ms,
                    status: NodeStatus::Active,
                    last_batch_seq: 0,
                    agent_version: agent_version.to_owned(),
                }
            })
            .clone();

        (became_active, state)
    }

    /// Cambia el estado de un nodo. Devuelve `Some(estado)` solo si hubo transición real.
    pub fn set_status(&self, node_id: &str, status: NodeStatus) -> Option<NodeState> {
        let mut guard = self.nodes.write().unwrap_or_else(|e| e.into_inner());
        let entry = guard.get_mut(node_id)?;
        if entry.status == status {
            return None;
        }
        entry.status = status;
        Some(entry.clone())
    }

    /// Devuelve una copia del estado actual de todos los nodos registrados.
    #[must_use]
    pub fn snapshot(&self) -> Vec<NodeState> {
        let guard = self.nodes.read().unwrap_or_else(|e| e.into_inner());
        guard.values().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracks_heartbeat_transitions_and_snapshot() {
        let registry = NodeRegistry::new();

        let (became_active, state) = registry.record_heartbeat("node-1", "0.1.0", 1_000);
        assert!(became_active);
        assert_eq!(state.status, NodeStatus::Active);

        // Segundo latido consecutivo no dispara nueva transición.
        let (became_active_again, _) = registry.record_heartbeat("node-1", "0.1.0", 6_000);
        assert!(!became_active_again);

        // Transición a inactivo.
        let inactive = registry
            .set_status("node-1", NodeStatus::Inactive)
            .expect("should transition to inactive");
        assert_eq!(inactive.status, NodeStatus::Inactive);
        assert!(
            registry
                .set_status("node-1", NodeStatus::Inactive)
                .is_none()
        );

        // Nuevo latido vuelve a marcar activo.
        let (recovered, state) = registry.record_heartbeat("node-1", "0.1.1", 25_000);
        assert!(recovered);
        assert_eq!(state.status, NodeStatus::Active);
        assert_eq!(state.agent_version, "0.1.1");
        assert_eq!(registry.snapshot().len(), 1);
    }
}
