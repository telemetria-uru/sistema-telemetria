//! Módulos compartidos del servidor central (`ingesta-grpc` y `api-consulta`).

pub mod aggregator;
pub mod heartbeat;
pub mod influx;
pub mod ingest;
pub mod percentile;
pub mod point;
pub mod queue;
pub mod registry;
