//! Código generado a partir de `telemetry.proto`, compartido por el agente y el servidor.

/// Mensajes y servicios del paquete `telemetry.v1`.
pub mod v1 {
    tonic::include_proto!("telemetry.v1");
}

#[cfg(test)]
mod tests {
    use super::v1::{MemoryStats, MetricBatch, MetricSample};
    use prost::Message;

    // El servidor debe distinguir un grupo no capturado de un valor en cero.
    #[test]
    fn uncaptured_groups_stay_absent_after_encoding() {
        let batch = MetricBatch {
            node_id: "node-1".into(),
            batch_seq: 7,
            agent_start_ms: 1_000,
            samples: vec![
                MetricSample {
                    memory: Some(MemoryStats {
                        swap_used_bytes: Some(0),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                MetricSample {
                    memory: Some(MemoryStats::default()),
                    ..Default::default()
                },
            ],
        };

        let decoded = MetricBatch::decode(batch.encode_to_vec().as_slice()).unwrap();

        let swap = |i: usize| decoded.samples[i].memory.as_ref().unwrap().swap_used_bytes;
        assert_eq!(swap(0), Some(0));
        assert_eq!(swap(1), None);
        assert!(decoded.samples[0].load.is_none());
        assert_eq!(decoded, batch);
    }
}
