// Vista de overhead del agente: tabla de cumplimiento p95 y gráficos frente a los umbrales
// de la Tabla 4.2 (Figura 4.15, issue #32).

import { nodeLineColor } from '../nodeColors'
import { MultiSeriesChart } from './MultiSeriesChart'
import type { NamedSeries, OverheadViewData } from '../types/telemetry'

interface OverheadViewProps {
  windowLabel: string
  data: OverheadViewData | null
  loading: boolean
}

// Umbrales objetivo definidos en la Tabla 4.2 de la tesis.
const CPU_LIMIT_PCT = 2
const RAM_LIMIT_MB = 50
// 1 % de un enlace de 1 Gbps equivale a 10 000 kbps.
const BANDWIDTH_LIMIT_KBPS = 10_000

function formatNum(value: number, digits: number = 1): string {
  return value.toFixed(digits).replace('.', ',')
}

function ComplianceBadge({ ok, label }: { ok: boolean; label: string }) {
  return (
    <span
      className={`compliance-badge ${ok ? 'compliance-badge--ok' : 'compliance-badge--fail'}`}
      aria-label={`${label}: ${ok ? 'cumple' : 'excede el umbral'}`}
    >
      {ok ? '✓' : '✗'}
    </span>
  )
}

// Las series llegan ordenadas por nodo, igual que las tarjetas y el mapa.
function withNodeColors(series: NamedSeries[] = []): NamedSeries[] {
  return series.map((item, index) => ({ ...item, color: nodeLineColor(index) }))
}

export function OverheadView({ windowLabel, data, loading }: OverheadViewProps) {
  const summaries = data?.summaries ?? []

  return (
    <div className="overhead-view" aria-label="Overhead del agente">
      <section className="events-panel">
        <div className="events-panel__head">
          <h2 className="section-heading">
            Consumo del agente frente a los criterios de la Tabla 4.2 · ventana seleccionada:{' '}
            {windowLabel}
          </h2>
          {loading && <span className="detail-header__loading">Actualizando…</span>}
        </div>

        <div className="table-wrap">
          <table className="events-table overhead-table">
            <thead>
              <tr>
                <th scope="col">Nodo</th>
                <th scope="col">CPU media</th>
                <th scope="col">CPU p95</th>
                <th scope="col">Objetivo</th>
                <th scope="col">RAM media</th>
                <th scope="col">RAM p95</th>
                <th scope="col">Objetivo</th>
                <th scope="col">Ancho de banda medio</th>
                <th scope="col">Ancho de banda p95</th>
                <th scope="col">Objetivo</th>
              </tr>
            </thead>
            <tbody>
              {summaries.length === 0 ? (
                <tr>
                  <td colSpan={10} className="events-table__empty">
                    Sin muestras de autoobservación del agente en la ventana seleccionada.
                  </td>
                </tr>
              ) : (
                summaries.map((row) => {
                  const cpuOk = row.cpuP95Pct < CPU_LIMIT_PCT
                  const ramOk = row.ramP95Mb < RAM_LIMIT_MB
                  const bwOk = row.telemetryP95Kbps < BANDWIDTH_LIMIT_KBPS

                  return (
                    <tr key={row.nodeId}>
                      <td className="mono">{row.nodeId}</td>
                      <td className="mono">{formatNum(row.cpuMeanPct)} %</td>
                      <td className="mono">{formatNum(row.cpuP95Pct)} %</td>
                      <td>
                        <ComplianceBadge ok={cpuOk} label={`CPU ${row.nodeId}`} />
                      </td>
                      <td className="mono">{formatNum(row.ramMeanMb)} MB</td>
                      <td className="mono">{formatNum(row.ramP95Mb)} MB</td>
                      <td>
                        <ComplianceBadge ok={ramOk} label={`RAM ${row.nodeId}`} />
                      </td>
                      <td className="mono">{formatNum(row.telemetryMeanKbps)} kbps</td>
                      <td className="mono">{formatNum(row.telemetryP95Kbps)} kbps</td>
                      <td>
                        <ComplianceBadge ok={bwOk} label={`Ancho de banda ${row.nodeId}`} />
                      </td>
                    </tr>
                  )
                })
              )}
            </tbody>
          </table>
        </div>

        <p className="overhead-note">
          La marca de cumplimiento se calcula con el percentil 95 de cada nodo. Fuente:
          autoobservación del agente; el observador externo de la sección 3.4 se registra por
          separado.
        </p>
      </section>

      <section className="charts-grid" aria-label="Gráficos comparativos de overhead por nodo">
        <MultiSeriesChart
          title="CPU del agente por nodo (%)"
          unit="%"
          series={withNodeColors(data?.cpuByNode)}
          threshold={{ value: CPU_LIMIT_PCT, label: 'umbral 2 %' }}
        />
        <MultiSeriesChart
          title="RAM del agente por nodo (MB)"
          unit="MB"
          series={withNodeColors(data?.ramByNode)}
          threshold={{ value: RAM_LIMIT_MB, label: 'umbral 50 MB' }}
        />
        <MultiSeriesChart
          title="Ancho de banda de telemetría por nodo (kbps)"
          unit="kbps"
          series={withNodeColors(data?.bandwidthByNode)}
          legendMean
          threshold={{ value: BANDWIDTH_LIMIT_KBPS, label: 'umbral 1 % del enlace' }}
        />
      </section>
    </div>
  )
}
