//! Módulos compartidos del servidor central (`ingesta-grpc` y `api-consulta`).

pub mod aggregator;
pub mod flux;
pub mod heartbeat;
pub mod influx;
pub mod ingest;
pub mod live;
pub mod live_hub;
pub mod percentile;
pub mod point;
pub mod query_api;
pub mod queue;
pub mod registry;
