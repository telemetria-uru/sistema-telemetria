//! Cálculo de percentiles p50, p95 y p99 a partir de histogramas dispersos de latencia
//! (sección 4.3.2, `telemetry.proto` y Figura 4.6).

use std::collections::BTreeMap;

use telemetry_proto::v1::LatencyBucket;

/// Límite inferior base del intervalo 0 en milisegundos (`0,05 * 1,05^0`).
const BASE_MS: f64 = 0.05;
/// Factor geométrico de crecimiento por intervalo (`1,05`).
const GROWTH_FACTOR: f64 = 1.05;
/// Cota superior del histograma en milisegundos (30 s).
const MAX_LATENCY_MS: f64 = 30_000.0;

/// Calculador de percentiles sobre histogramas logarítmicos dispersos.
#[derive(Debug, Default, Clone, Copy)]
pub struct PercentileCalculator;

impl PercentileCalculator {
    /// Fusiona varios histogramas dispersos sumando conteos por índice en orden ascendente.
    #[must_use]
    pub fn merge(histograms: &[&[LatencyBucket]]) -> Vec<LatencyBucket> {
        let mut counts: BTreeMap<u32, u32> = BTreeMap::new();
        for hist in histograms {
            for bucket in *hist {
                if bucket.count == 0 {
                    continue;
                }
                counts
                    .entry(bucket.index)
                    .and_modify(|acc| *acc = acc.saturating_add(bucket.count))
                    .or_insert(bucket.count);
            }
        }

        counts
            .into_iter()
            .map(|(index, count)| LatencyBucket { index, count })
            .collect()
    }

    /// Devuelve los límites `[inferior, superior]` en milisegundos del intervalo `index`.
    #[must_use]
    pub fn bucket_bounds_ms(index: u32) -> (f64, f64) {
        let idx = i32::try_from(index).unwrap_or(i32::MAX - 1);
        let low = (BASE_MS * GROWTH_FACTOR.powi(idx)).min(MAX_LATENCY_MS);
        let high = (BASE_MS * GROWTH_FACTOR.powi(idx.saturating_add(1))).min(MAX_LATENCY_MS);
        (low, high.max(low))
    }

    /// Calcula los cuantiles solicitados (`0.0..=1.0`) interpolando linealmente dentro del intervalo.
    #[must_use]
    pub fn percentiles(buckets: &[LatencyBucket], quantiles: &[f64]) -> Vec<Option<f64>> {
        let total: u64 = buckets.iter().map(|b| u64::from(b.count)).sum();
        if total == 0 {
            return vec![None; quantiles.len()];
        }

        // Garantiza orden ascendente por índice aunque el emisor no los haya ordenado.
        let mut sorted: Vec<&LatencyBucket> = buckets.iter().filter(|b| b.count > 0).collect();
        sorted.sort_unstable_by_key(|b| b.index);

        quantiles
            .iter()
            .map(|&q| Some(interpolate_quantile(&sorted, total, q.clamp(0.0, 1.0))))
            .collect()
    }

    /// Atajo para obtener `(p50, p95, p99)` en milisegundos, o `None` si el histograma está vacío.
    #[must_use]
    pub fn p50_p95_p99(buckets: &[LatencyBucket]) -> Option<(f64, f64, f64)> {
        let values = Self::percentiles(buckets, &[0.50, 0.95, 0.99]);
        Some((values[0]?, values[1]?, values[2]?))
    }
}

fn interpolate_quantile(sorted: &[&LatencyBucket], total: u64, quantile: f64) -> f64 {
    #[allow(clippy::cast_precision_loss)]
    let target = quantile * total as f64;
    let mut cumulative: u64 = 0;

    for bucket in sorted {
        let count = u64::from(bucket.count);
        let next_cumulative = cumulative.saturating_add(count);
        #[allow(clippy::cast_precision_loss)]
        if (next_cumulative as f64) >= target {
            let (low, high) = PercentileCalculator::bucket_bounds_ms(bucket.index);
            let within = (target - cumulative as f64).clamp(0.0, count as f64);
            let fraction = if count > 0 {
                within / count as f64
            } else {
                0.0
            };
            return low + (high - low) * fraction;
        }
        cumulative = next_cumulative;
    }

    sorted
        .last()
        .map_or(0.0, |b| PercentileCalculator::bucket_bounds_ms(b.index).1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_histogram_returns_none() {
        assert_eq!(PercentileCalculator::p50_p95_p99(&[]), None);
        assert_eq!(
            PercentileCalculator::p50_p95_p99(&[LatencyBucket {
                index: 10,
                count: 0
            }]),
            None
        );
    }

    #[test]
    fn bucket_bounds_follow_proto_geometric_formula() {
        let (low0, high0) = PercentileCalculator::bucket_bounds_ms(0);
        assert!((low0 - 0.05).abs() < 1e-9);
        assert!((high0 - 0.0525).abs() < 1e-9);

        // Índice muy alto queda acotado a 30 s.
        let (low_max, high_max) = PercentileCalculator::bucket_bounds_ms(500);
        assert!((low_max - MAX_LATENCY_MS).abs() < 1e-9);
        assert!((high_max - MAX_LATENCY_MS).abs() < 1e-9);
    }

    #[test]
    fn percentiles_are_monotonic_and_within_expected_buckets() {
        // 50 muestras en intervalo 10, 45 en intervalo 50, 5 en intervalo 100.
        let hist = vec![
            LatencyBucket {
                index: 10,
                count: 50,
            },
            LatencyBucket {
                index: 50,
                count: 45,
            },
            LatencyBucket {
                index: 100,
                count: 5,
            },
        ];

        let (p50, p95, p99) = PercentileCalculator::p50_p95_p99(&hist).unwrap();
        let (low10, high10) = PercentileCalculator::bucket_bounds_ms(10);
        let (low50, high50) = PercentileCalculator::bucket_bounds_ms(50);
        let (low100, high100) = PercentileCalculator::bucket_bounds_ms(100);

        assert!(p50 >= low10 && p50 <= high10);
        assert!(p95 >= low50 && p95 <= high50);
        assert!(p99 >= low100 && p99 <= high100);
        assert!(p50 <= p95 && p95 <= p99);
    }

    #[test]
    fn merge_combines_sparse_histograms_in_index_order() {
        let a = [
            LatencyBucket {
                index: 20,
                count: 3,
            },
            LatencyBucket { index: 5, count: 2 },
        ];
        let b = [
            LatencyBucket { index: 5, count: 4 },
            LatencyBucket {
                index: 30,
                count: 1,
            },
        ];

        let merged = PercentileCalculator::merge(&[&a, &b]);
        assert_eq!(
            merged,
            vec![
                LatencyBucket { index: 5, count: 6 },
                LatencyBucket {
                    index: 20,
                    count: 3
                },
                LatencyBucket {
                    index: 30,
                    count: 1
                },
            ]
        );
    }
}
