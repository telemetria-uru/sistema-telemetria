use std::collections::BTreeMap;

use telemetry_proto::v1::{LatencyBucket, Protocol, RequestStats};

/// Intervalos del histograma (sección 4.3.2): el primero empieza en 0,05 ms y cada uno es un 5 % mayor.
const FIRST_MS: f64 = 0.05;
const GROWTH: f64 = 1.05;
/// Intervalo que contiene los 30 s.
const LAST_INDEX: u16 = 272;

/// Distribución de latencias de un segundo.
#[derive(Debug, Default)]
pub struct LatencyHistogram {
    buckets: BTreeMap<u16, u32>,
}

impl LatencyHistogram {
    pub fn record(&mut self, ms: f64) {
        *self.buckets.entry(Self::index(ms)).or_default() += 1;
    }

    /// Solo los intervalos no vacíos, en orden de índice.
    pub fn to_sparse(&self) -> Vec<LatencyBucket> {
        self.buckets
            .iter()
            .map(|(&index, &count)| LatencyBucket {
                index: index.into(),
                count,
            })
            .collect()
    }

    fn index(ms: f64) -> u16 {
        let index = (ms / FIRST_MS).ln() / GROWTH.ln();
        // La conversión satura: los valores menores que 0,05 ms van al primer intervalo.
        (index as u16).min(LAST_INDEX)
    }
}

#[derive(Debug, Default)]
struct Counters {
    total: u32,
    errors: u32,
    histogram: LatencyHistogram,
}

/// Contadores e histogramas por protocolo, acumulados hasta que el planificador los toma cada segundo.
#[derive(Debug, Default)]
pub struct RequestAggregator {
    http1: Counters,
    grpc: Counters,
}

impl RequestAggregator {
    pub fn record(&mut self, protocol: Protocol, latency_ms: f64, ok: bool) {
        let counters = match protocol {
            Protocol::Http1 => &mut self.http1,
            Protocol::Grpc => &mut self.grpc,
            Protocol::Unspecified => return,
        };
        counters.total += 1;
        counters.errors += u32::from(!ok);
        counters.histogram.record(latency_ms);
    }

    /// Entrega lo acumulado y vuelve a empezar. Sin peticiones, los contadores valen cero pero se informan.
    pub fn take(&mut self) -> Vec<RequestStats> {
        let taken = std::mem::take(self);
        [(Protocol::Http1, taken.http1), (Protocol::Grpc, taken.grpc)]
            .map(|(protocol, counters)| RequestStats {
                protocol: protocol.into(),
                total: counters.total,
                errors: counters.errors,
                latency_histogram: counters.histogram.to_sparse(),
            })
            .into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_latency_falls_inside_its_bucket() {
        let mut ms = FIRST_MS;
        while ms < 30_000.0 {
            let index = LatencyHistogram::index(ms);
            let lower = FIRST_MS * GROWTH.powi(index.into());
            let upper = lower * GROWTH;
            // Tolerancia para los valores que caen justo en el límite entre dos intervalos.
            assert!(
                lower <= ms * (1.0 + 1e-9) && ms < upper * (1.0 + 1e-9),
                "{ms} ms in bucket {index} [{lower}, {upper})"
            );
            // Error relativo si se toma el punto medio del intervalo.
            assert!(((lower + upper) / 2.0 - ms).abs() / ms <= 0.0251);
            ms *= 1.003;
        }
    }

    #[test]
    fn out_of_range_latencies_go_to_the_end_buckets() {
        assert_eq!(LatencyHistogram::index(0.0), 0);
        assert_eq!(LatencyHistogram::index(0.001), 0);
        assert_eq!(LatencyHistogram::index(29_999.0), LAST_INDEX);
        assert_eq!(LatencyHistogram::index(3_600_000.0), LAST_INDEX);
    }

    #[test]
    fn counts_by_protocol_and_restarts_after_take() {
        let mut aggregator = RequestAggregator::default();
        aggregator.record(Protocol::Http1, 1.0, true);
        aggregator.record(Protocol::Http1, 1.0, false);
        aggregator.record(Protocol::Http1, 500.0, true);
        aggregator.record(Protocol::Grpc, 2.0, true);

        let [http1, grpc] = aggregator.take().try_into().unwrap();
        assert_eq!((http1.total, http1.errors), (3, 1));
        assert_eq!((grpc.total, grpc.errors), (1, 0));
        let counts: Vec<u32> = http1.latency_histogram.iter().map(|b| b.count).collect();
        assert_eq!(counts, [2, 1]);
        assert!(http1.latency_histogram[0].index < http1.latency_histogram[1].index);

        let empty = aggregator.take();
        assert_eq!(empty.len(), 2);
        assert!(
            empty
                .iter()
                .all(|s| s.total == 0 && s.latency_histogram.is_empty())
        );
    }
}
