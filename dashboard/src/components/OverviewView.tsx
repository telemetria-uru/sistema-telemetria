// Vista general de nodos: tarjetas, resumen del sistema y registro de eventos (Figura 4.13, issue #30).

import { Sparkline } from './Sparkline'
import type { NodeStatusLogEntry, NodeSummary, SeriesPoint } from '../types/telemetry'

interface OverviewViewProps {
  nodes: NodeSummary[]
  seriesByNode: Record<string, SeriesPoint[]>
  statusEvents: NodeStatusLogEntry[]
  onSelectNode: (nodeId: string) => void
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

function formatDecimal(value: number, digits: number = 1): string {
  return value.toFixed(digits).replace('.', ',')
}

export function OverviewView({
  nodes,
  seriesByNode,
  statusEvents,
  onSelectNode,
}: OverviewViewProps) {
  const activeNodes = nodes.filter((node) => node.status === 'active')

  // Métricas agregadas del sistema (Figura 4.13 · Resumen del sistema).
  const totalThroughputRps = activeNodes.reduce((sum, node) => sum + node.throughputRps, 0)
  const p95Candidates = activeNodes
    .map((node) => node.p95LatencyMs)
    .filter((v): v is number => v !== null)
  const globalP95Ms =
    p95Candidates.length > 0 ? Math.max(...p95Candidates) : null

  const weightedErrorRatePct =
    totalThroughputRps > 0
      ? activeNodes.reduce((sum, node) => sum + node.errorRatePct * node.throughputRps, 0) /
        totalThroughputRps
      : activeNodes.length > 0
        ? activeNodes.reduce((sum, node) => sum + node.errorRatePct, 0) / activeNodes.length
        : 0

  const totalTelemetryKbps = activeNodes.reduce(
    (sum, node) => sum + (node.telemetryKbps ?? 0),
    0,
  )

  return (
    <div className="overview" role="tabpanel" aria-label="Vista general">
      {nodes.length === 0 ? (
        <section className="view-panel">
          <h2 className="view-panel__title">Sin nodos registrados</h2>
          <p className="view-panel__hint">
            Cuando los agentes envíen latidos a <code>ingesta-grpc</code>, aparecerán sus tarjetas
            en esta vista.
          </p>
        </section>
      ) : (
        <section className="node-grid" aria-label="Tarjetas de nodos">
          {nodes.map((node) => {
            const isActive = node.status === 'active'
            const ramGb = node.ramUsedMb / 1024
            const series = seriesByNode[node.nodeId] ?? []

            return (
              <article
                key={node.nodeId}
                className={`node-card ${isActive ? 'node-card--active' : 'node-card--inactive'}`}
              >
                <button
                  type="button"
                  className="node-card__trigger"
                  onClick={() => onSelectNode(node.nodeId)}
                  aria-label={`Abrir detalle de ${node.nodeId}`}
                >
                  <header className="node-card__header">
                    <div className="node-card__title-row">
                      <h2 className="node-card__name">{node.nodeId}</h2>
                      <span
                        className={`status-badge ${isActive ? 'status-badge--active' : 'status-badge--inactive'}`}
                      >
                        <span className="status-badge__dot" aria-hidden="true" />
                        {isActive
                          ? 'Activo'
                          : `Inactivo desde ${formatClock(node.lastHeartbeatMs)}`}
                      </span>
                    </div>
                    <p className="node-card__meta">
                      Último latido: {formatClock(node.lastHeartbeatMs)} · agente{' '}
                      {node.agentVersion ? `v${node.agentVersion}` : '—'}
                    </p>
                  </header>

                  <dl className="node-card__metrics">
                    <div className="metric-cell">
                      <dt>CPU</dt>
                      <dd>{formatDecimal(node.cpuPct)} %</dd>
                    </div>
                    <div className="metric-cell">
                      <dt>RAM</dt>
                      <dd>
                        {formatDecimal(ramGb)} GB · {formatDecimal(node.ramUsedPct, 0)} %
                      </dd>
                    </div>
                    <div className="metric-cell">
                      <dt>Peticiones</dt>
                      <dd>{formatDecimal(node.throughputRps, 0)} req/s</dd>
                    </div>
                    <div className="metric-cell">
                      <dt>Latencia p95</dt>
                      <dd>
                        {node.p95LatencyMs !== null
                          ? `${formatDecimal(node.p95LatencyMs)} ms`
                          : '—'}
                      </dd>
                    </div>
                    <div
                      className={`metric-cell ${node.errorRatePct >= 1 ? 'metric-cell--warn' : ''}`}
                    >
                      <dt>Errores</dt>
                      <dd>{formatDecimal(node.errorRatePct)} %</dd>
                    </div>
                  </dl>

                  <div className="node-card__chart">
                    <span className="node-card__chart-label">CPU · últimos 5 min</span>
                    <Sparkline
                      points={series}
                      label={`Serie de CPU de ${node.nodeId}`}
                      muted={!isActive}
                    />
                  </div>
                </button>
              </article>
            )
          })}
        </section>
      )}

      <section className="summary-strip" aria-label="Resumen del sistema">
        <h2 className="section-heading">Resumen del sistema</h2>
        <div className="summary-strip__grid">
          <div className="kpi-card">
            <span className="kpi-card__label">Throughput total</span>
            <strong className="kpi-card__value" data-testid="summary-throughput">
              {formatDecimal(totalThroughputRps, 0)} req/s
            </strong>
          </div>
          <div className="kpi-card">
            <span className="kpi-card__label">Latencia p95 global</span>
            <strong className="kpi-card__value" data-testid="summary-p95">
              {globalP95Ms !== null ? `${formatDecimal(globalP95Ms)} ms` : '—'}
            </strong>
          </div>
          <div className="kpi-card">
            <span className="kpi-card__label">Tasa de errores global</span>
            <strong className="kpi-card__value" data-testid="summary-errors">
              {formatDecimal(weightedErrorRatePct)} %
            </strong>
          </div>
          <div className="kpi-card">
            <span className="kpi-card__label">Ancho de banda de telemetría</span>
            <strong className="kpi-card__value" data-testid="summary-bandwidth">
              {formatDecimal(totalTelemetryKbps)} kbps
            </strong>
          </div>
        </div>
      </section>

      <section className="events-panel" aria-label="Registro de eventos de estado">
        <div className="events-panel__head">
          <h2 className="section-heading">Registro de eventos de estado</h2>
          <span className="events-panel__hint">
            Al seleccionar una tarjeta se abre la vista de detalle del nodo (Figura 4.14).
          </span>
        </div>

        <div className="table-wrap">
          <table className="events-table">
            <thead>
              <tr>
                <th scope="col">Hora</th>
                <th scope="col">Nodo</th>
                <th scope="col">Evento</th>
                <th scope="col">Detalle</th>
              </tr>
            </thead>
            <tbody>
              {statusEvents.length === 0 ? (
                <tr>
                  <td colSpan={4} className="events-table__empty">
                    Sin eventos de estado registrados en la sesión.
                  </td>
                </tr>
              ) : (
                statusEvents.map((event) => (
                  <tr key={event.id}>
                    <td className="mono">{formatClock(event.timestampMs)}</td>
                    <td className="mono">{event.nodeId}</td>
                    <td>
                      <span
                        className={`status-badge ${event.status === 'active' ? 'status-badge--active' : 'status-badge--inactive'}`}
                      >
                        <span className="status-badge__dot" aria-hidden="true" />
                        {event.status === 'active' ? 'Activo' : 'Inactivo'}
                      </span>
                    </td>
                    <td>{event.detail}</td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  )
}
