// Vista de detalle de un nodo organizada en las tres subdimensiones de la Tabla 4.1 (Figura 4.14, issue #31).

import { MultiSeriesChart } from './MultiSeriesChart'
import {
  resolveWindowBounds,
  type NodeDetailData,
  type NodeSummary,
  type SeriesPoint,
  type TimeWindow,
} from '../types/telemetry'

interface NodeDetailViewProps {
  nodes: NodeSummary[]
  selectedNodeId: string | null
  onSelectNode: (nodeId: string) => void
  detail: NodeDetailData | null
  loading: boolean
  timeWindow?: TimeWindow
}

// Extiende el último estado conocido hasta el final de la ventana para evitar gráficos vacíos (#69).
function buildNodeStatusSeries(
  rawPoints: SeriesPoint[],
  currentNode: NodeSummary,
  window: TimeWindow,
): SeriesPoint[] {
  const bounds = resolveWindowBounds(window)
  const fromMs = Date.parse(bounds.from)
  const toMs = Date.parse(bounds.to)

  if (rawPoints.length === 0) {
    const val = currentNode.status === 'active' ? 1 : 0
    return [
      { timestampMs: fromMs, value: val },
      { timestampMs: toMs, value: val },
    ]
  }

  const sorted = [...rawPoints].sort((a, b) => a.timestampMs - b.timestampMs)
  const result: SeriesPoint[] = []
  let priorPoint: SeriesPoint | undefined

  for (const pt of sorted) {
    if (pt.timestampMs < fromMs) {
      priorPoint = pt
    } else {
      if (priorPoint && result.length === 0) {
        result.push({ timestampMs: fromMs, value: priorPoint.value })
      }
      result.push(pt)
    }
  }

  if (result.length === 0 && priorPoint) {
    result.push({ timestampMs: fromMs, value: priorPoint.value })
  }

  const last = result[result.length - 1]
  if (last && last.timestampMs < toMs) {
    result.push({ timestampMs: toMs, value: last.value })
  }

  return result
}

function formatClock(timestampMs: number): string {
  if (timestampMs <= 0) {
    return '—'
  }
  return new Date(timestampMs).toLocaleTimeString('es-VE', {
    hour12: false,
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  })
}

export function NodeDetailView({
  nodes,
  selectedNodeId,
  onSelectNode,
  detail,
  loading,
  timeWindow = { preset: '5m' },
}: NodeDetailViewProps) {
  const currentNode =
    nodes.find((node) => node.nodeId === selectedNodeId) ?? nodes[0] ?? null

  if (!currentNode) {
    return (
      <section className="view-panel" aria-label="Detalle de nodo">
        <h2 className="view-panel__title">Detalle de nodo</h2>
        <p className="view-panel__hint">No hay nodos disponibles para inspeccionar.</p>
      </section>
    )
  }

  const isActive = currentNode.status === 'active'
  const diskSubtitle =
    detail && detail.disks.length > 0
      ? detail.disks.map((disk) => disk.mountPoint).join(' · ')
      : 'Particiones reportadas por el nodo'
  const statusSeriesPoints = buildNodeStatusSeries(
    detail?.nodeStatus ?? [],
    currentNode,
    timeWindow,
  )

  return (
    <div className="detail-view" aria-label="Detalle de nodo">
      <section className="detail-header">
        <label className="detail-header__selector">
          <span>Nodo</span>
          <select
            aria-label="Seleccionar nodo"
            value={currentNode.nodeId}
            onChange={(event) => onSelectNode(event.target.value)}
          >
            {nodes.map((node) => (
              <option key={node.nodeId} value={node.nodeId}>
                {node.nodeId}
              </option>
            ))}
          </select>
        </label>

        <div className="detail-header__meta">
          <span
            className={`status-badge ${isActive ? 'status-badge--active' : 'status-badge--inactive'}`}
          >
            <span className="status-badge__dot" aria-hidden="true" />
            {isActive ? 'Activo' : 'Inactivo'}
          </span>
          <span className="mono">
            último latido {formatClock(currentNode.lastHeartbeatMs)} · agente{' '}
            {currentNode.agentVersion ? `v${currentNode.agentVersion}` : '—'}
          </span>
          {loading && <span className="detail-header__loading">Actualizando series…</span>}
        </div>
      </section>

      {/* Subdimensión 1: Recursos de hardware (variables 1 a 5) */}
      <section className="detail-section" aria-label="Recursos de hardware">
        <h2 className="section-heading">Recursos de hardware (variables 1 a 5)</h2>
        <div className="charts-grid">
          <MultiSeriesChart
            title="Uso de CPU · total y por núcleo (%)"
            unit="%"
            series={detail?.cpu ?? []}
            maxY={100}
          />
          <MultiSeriesChart
            title="Carga promedio (1, 5 y 15 min)"
            unit=""
            series={detail?.load ?? []}
          />
          <MultiSeriesChart
            title="RAM y swap (MB)"
            unit="MB"
            series={detail?.memory ?? []}
          />
          <article className="chart-card">
            <header className="chart-card__head">
              <div>
                <h3 className="chart-card__title">Almacenamiento por partición (%)</h3>
                <p className="chart-card__subtitle">{diskSubtitle}</p>
              </div>
            </header>
            {!detail || detail.disks.length === 0 ? (
              <div className="chart-card__empty">Sin particiones reportadas en la ventana</div>
            ) : (
              <ul className="disk-list">
                {detail.disks.map((disk) => (
                  <li key={disk.mountPoint} className="disk-list__item">
                    <div className="disk-list__row">
                      <span className="mono">{disk.mountPoint}</span>
                      <span className="mono">
                        {disk.usedGb.toFixed(1).replace('.', ',')} GB ·{' '}
                        {disk.usedPct.toFixed(1).replace('.', ',')} %
                      </span>
                    </div>
                    <div className="disk-bar" aria-hidden="true">
                      <div
                        className="disk-bar__fill"
                        style={{ width: `${Math.min(100, Math.max(0, disk.usedPct))}%` }}
                      />
                    </div>
                  </li>
                ))}
              </ul>
            )}
          </article>
        </div>
      </section>

      {/* Subdimensión 2: Rendimiento de red (variables 6 a 10) */}
      <section className="detail-section" aria-label="Rendimiento de red">
        <h2 className="section-heading">Rendimiento de red (variables 6 a 10)</h2>
        <div className="charts-grid">
          <MultiSeriesChart
            title="Latencia de respuesta (ms)"
            unit="ms"
            series={detail?.latency ?? []}
          />
          <MultiSeriesChart
            title="Throughput de peticiones (req/s)"
            unit="req/s"
            series={detail?.throughput ?? []}
          />
          <MultiSeriesChart
            title="Throughput de red (Mbps) y utilización del enlace"
            subtitle={`Utilización actual del enlace: ${(detail?.linkUtilizationPct ?? 0).toFixed(2).replace('.', ',')} %`}
            unit="Mbps"
            series={detail?.network ?? []}
          />
          <MultiSeriesChart
            title="Tasa de errores (%)"
            subtitle="HTTP 4xx/5xx y grpc-status ≠ OK"
            unit="%"
            series={detail?.errorRate ?? []}
          />
        </div>
      </section>

      {/* Subdimensión 3: Overhead del agente (variables 12 a 14) y estado (variable 11) */}
      <section className="detail-section" aria-label="Overhead del agente y estado">
        <h2 className="section-heading">Overhead del agente (variables 12 a 14) y estado (11)</h2>
        <div className="charts-grid">
          <MultiSeriesChart
            title="CPU del agente (%)"
            unit="%"
            series={detail?.agentCpu ?? []}
            threshold={{ value: 2, label: 'objetivo < 2 %' }}
          />
          <MultiSeriesChart
            title="RAM del agente (MB)"
            unit="MB"
            series={detail?.agentRam ?? []}
            threshold={{ value: 50, label: 'objetivo < 50 MB' }}
          />
          <MultiSeriesChart
            title="Ancho de banda de telemetría (kbps)"
            unit="kbps"
            series={detail?.agentBandwidth ?? []}
            legendMean
            threshold={{ value: 10_000, label: 'objetivo < 1 % del enlace' }}
          />
          <MultiSeriesChart
            title="Estado del nodo (variable 11)"
            subtitle="1 = activo · 0 = inactivo en la ventana"
            unit=""
            series={[
              {
                id: 'status',
                label: 'activo / inactivo',
                points: statusSeriesPoints,
                color: 'var(--line-d)',
              },
            ]}
            maxY={1}
          />
        </div>
      </section>
    </div>
  )
}
