// Vista general de nodos: tarjetas, resumen del sistema y registro de eventos (Figura 4.13, issue #30).

import type { CSSProperties } from 'react'
import { nodeLineColor } from '../nodeColors'
import { Sparkline } from './Sparkline'
import { SystemTopologyMap } from './SystemTopologyMap'
import type {
  LiveConnectionState,
  NodeStatusLogEntry,
  NodeSummary,
  SeriesPoint,
} from '../types/telemetry'

interface OverviewViewProps {
  nodes: NodeSummary[]
  seriesByNode: Record<string, SeriesPoint[]>
  statusEvents: NodeStatusLogEntry[]
  liveState?: LiveConnectionState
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

function formatDuration(ms: number): string {
  const seconds = Math.max(1, Math.round(ms / 1000))
  if (seconds < 60) {
    return `${seconds} s`
  }
  const minutes = Math.round(seconds / 60)
  return minutes < 60 ? `${minutes} min` : `${Math.floor(minutes / 60)} h ${minutes % 60} min`
}

// Explica el cambio a partir del evento anterior del mismo nodo; la lista va del más reciente al más antiguo.
function describeStatusEvent(events: NodeStatusLogEntry[], index: number): string {
  const event = events[index]
  if (!event || event.status === 'inactive') {
    return 'Dejó de enviar latidos'
  }
  const previous = events.slice(index + 1).find((other) => other.nodeId === event.nodeId)
  return previous?.status === 'inactive'
    ? `Volvió tras ${formatDuration(event.timestampMs - previous.timestampMs)} inactivo`
    : 'El servidor empezó a recibir sus latidos'
}

function loadLevelClass(pct: number): string {
  if (pct >= 85) {
    return 'micro-bar__fill--high'
  }
  if (pct >= 70) {
    return 'micro-bar__fill--elevated'
  }
  return ''
}

export function OverviewView({
  nodes,
  seriesByNode,
  statusEvents,
  liveState = 'idle',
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
    <div className="overview" aria-label="Vista general">
      {nodes.length === 0 ? (
        <section className="view-panel">
          <h2 className="view-panel__title">Sin nodos registrados</h2>
          <p className="view-panel__hint">
            Cuando los agentes envíen latidos a <code>ingesta-grpc</code>, aparecerán sus tarjetas
            en esta vista.
          </p>
        </section>
      ) : (
        <>
          <SystemTopologyMap
            nodes={nodes}
            liveState={liveState}
            onSelectNode={onSelectNode}
          />
          <section className="node-grid" aria-label="Tarjetas de nodos">
          {nodes.map((node, index) => {
            const isActive = node.status === 'active'
            const ramGb = node.ramUsedMb / 1024
            const series = seriesByNode[node.nodeId] ?? []
            const lineColor = nodeLineColor(index)

            return (
              <article
                key={node.nodeId}
                className={`node-card ${isActive ? 'node-card--active' : 'node-card--inactive'}`}
                style={{ '--node-line': isActive ? lineColor : 'var(--hairline-strong)' } as CSSProperties}
              >
                <button
                  type="button"
                  className="node-card__trigger"
                  onClick={() => onSelectNode(node.nodeId)}
                  aria-label={`Abrir detalle de ${node.nodeId}`}
                >
                  <header className="node-card__header">
                    <div className="node-card__title-row">
                      <h2 className="node-card__name">
                        <span className="station-ring" aria-hidden="true" />
                        {node.nodeId}
                      </h2>
                      <span
                        className={`status-badge ${isActive ? 'status-badge--active' : 'status-badge--inactive'}`}
                      >
                        <span className="status-badge__dot" aria-hidden="true" />
                        {isActive
                          ? 'Activo'
                          : `Inactivo desde ${formatClock(node.lastHeartbeatMs)}`}
                      </span>
                    </div>
                    <div className="node-card__meta">
                      <span>Último latido {formatClock(node.lastHeartbeatMs)}</span>
                      {node.agentVersion && (
                        <span className="version-tag mono">v{node.agentVersion}</span>
                      )}
                    </div>
                  </header>

                  {/* Nivel 1: recursos principales con barra de proporción e intensidad semántica */}
                  <dl className="node-card__primary">
                    <div className="primary-metric">
                      <div className="primary-metric__row">
                        <dt>CPU</dt>
                        <dd>{formatDecimal(node.cpuPct)} %</dd>
                      </div>
                      <div className="micro-bar" aria-hidden="true">
                        <div
                          className={`micro-bar__fill ${loadLevelClass(node.cpuPct)}`}
                          style={{ width: `${Math.min(100, Math.max(0, node.cpuPct))}%` }}
                        />
                      </div>
                    </div>
                    <div className="primary-metric">
                      <div className="primary-metric__row">
                        <dt>RAM</dt>
                        <dd>
                          {formatDecimal(ramGb)}
                          <span className="metric-unit"> GB</span>{' '}
                          <span className="primary-metric__sub">
                            ({formatDecimal(node.ramUsedPct, 0)} %)
                          </span>
                        </dd>
                      </div>
                      <div className="micro-bar" aria-hidden="true">
                        <div
                          className={`micro-bar__fill ${loadLevelClass(node.ramUsedPct)}`}
                          style={{ width: `${Math.min(100, Math.max(0, node.ramUsedPct))}%` }}
                        />
                      </div>
                    </div>
                  </dl>

                  {/* Nivel 2: tráfico y calidad de respuesta en 3 columnas simétricas */}
                  <dl className="node-card__secondary">
                    <div className="secondary-metric">
                      <dt>Peticiones</dt>
                      <dd>
                        {formatDecimal(node.throughputRps, 0)}
                        <span className="metric-unit"> req/s</span>
                      </dd>
                    </div>
                    <div className="secondary-metric">
                      <dt>Latencia p95</dt>
                      <dd>
                        {node.p95LatencyMs !== null ? (
                          <>
                            {formatDecimal(node.p95LatencyMs)}
                            <span className="metric-unit"> ms</span>
                          </>
                        ) : (
                          <span className="metric-empty">—</span>
                        )}
                      </dd>
                    </div>
                    <div
                      className={`secondary-metric ${node.errorRatePct >= 1 ? 'secondary-metric--warn' : ''}`}
                    >
                      <dt>Errores</dt>
                      <dd>
                        {formatDecimal(node.errorRatePct)}
                        <span className="metric-unit"> %</span>
                      </dd>
                    </div>
                  </dl>

                  <div className="node-card__chart">
                    <div className="node-card__chart-head">
                      <span className="node-card__chart-label">CPU · últimos 5 min</span>
                      <span className="node-card__cta" aria-hidden="true">
                        Ver detalle →
                      </span>
                    </div>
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
        </>
      )}

      <section className="summary-strip" aria-label="Resumen del sistema">
        <div className="summary-strip__head">
          <h2 className="section-heading">Resumen del sistema</h2>
        </div>
        <div className="summary-strip__grid">
          <div className="kpi-card">
            <div className="kpi-card__top">
              <svg className="kpi-card__icon" viewBox="0 0 16 16" aria-hidden="true">
                <path d="M1.5 8h3l1.75-4.5L9.5 12.5 11.25 8H14.5" />
              </svg>
              <span className="kpi-card__label">Throughput total</span>
            </div>
            <strong className="kpi-card__value" data-testid="summary-throughput">
              {formatDecimal(totalThroughputRps, 0)}
              <span className="kpi-card__unit"> req/s</span>
            </strong>
            <span className="kpi-card__sub">Suma en nodos activos</span>
          </div>

          <div className="kpi-card">
            <div className="kpi-card__top">
              <svg className="kpi-card__icon" viewBox="0 0 16 16" aria-hidden="true">
                <circle cx="8" cy="8" r="6" />
                <path d="M8 4.8V8l2.2 1.4" />
              </svg>
              <span className="kpi-card__label">Latencia p95 máxima</span>
            </div>
            <strong className="kpi-card__value" data-testid="summary-p95">
              {globalP95Ms !== null ? (
                <>
                  {formatDecimal(globalP95Ms)}
                  <span className="kpi-card__unit"> ms</span>
                </>
              ) : (
                <span className="kpi-card__empty">—</span>
              )}
            </strong>
            <span className="kpi-card__sub">Peor p95 entre nodos</span>
          </div>

          <div className={`kpi-card ${weightedErrorRatePct >= 1 ? 'kpi-card--warn' : ''}`}>
            <div className="kpi-card__top">
              <svg className="kpi-card__icon" viewBox="0 0 16 16" aria-hidden="true">
                <path d="M8 2.2 14.2 13H1.8L8 2.2Z" />
                <path d="M8 6.3v3.2" />
                <circle cx="8" cy="11.3" r="0.5" fill="currentColor" stroke="none" />
              </svg>
              <span className="kpi-card__label">Tasa de errores global</span>
            </div>
            <strong className="kpi-card__value" data-testid="summary-errors">
              {formatDecimal(weightedErrorRatePct)}
              <span className="kpi-card__unit"> %</span>
            </strong>
            <span className="kpi-card__sub">Ponderada por tráfico</span>
          </div>

          <div className="kpi-card">
            <div className="kpi-card__top">
              <svg className="kpi-card__icon" viewBox="0 0 16 16" aria-hidden="true">
                <path d="M3 12.5V9.5M6.3 12.5V7M9.7 12.5V5M13 12.5V3" />
              </svg>
              <span className="kpi-card__label">Ancho de banda de telemetría</span>
            </div>
            <strong className="kpi-card__value" data-testid="summary-bandwidth">
              {formatDecimal(totalTelemetryKbps)}
              <span className="kpi-card__unit"> kbps</span>
            </strong>
            <span className="kpi-card__sub">Objetivo &lt; 1 % de 1 Gbps</span>
          </div>
        </div>
      </section>

      <section className="events-panel" aria-label="Registro de eventos de estado">
        <div className="events-panel__head">
          <h2 className="section-heading">Registro de eventos de estado</h2>
          <span className="events-panel__hint">
            {statusEvents.length}{' '}
            {statusEvents.length === 1 ? 'evento' : 'eventos'} · últimas 24 h
          </span>
        </div>

        <div className="table-wrap">
          {/* Roles explícitos: en móvil las filas usan grid y perderían la semántica de tabla. */}
          <table className="events-table" role="table">
            <thead role="rowgroup">
              <tr role="row">
                <th role="columnheader" scope="col" className="events-table__col-time">Hora</th>
                <th role="columnheader" scope="col" className="events-table__col-node">Nodo</th>
                <th role="columnheader" scope="col" className="events-table__col-status">Evento</th>
                <th role="columnheader" scope="col">Detalle</th>
              </tr>
            </thead>
            <tbody role="rowgroup">
              {statusEvents.length === 0 ? (
                <tr role="row">
                  <td role="cell" colSpan={4} className="events-table__empty">
                    Sin eventos de estado registrados en las últimas 24 h.
                  </td>
                </tr>
              ) : (
                statusEvents.map((event, index) => {
                  const nodeIdx = nodes.findIndex((n) => n.nodeId === event.nodeId)
                  const lineColor = nodeLineColor(nodeIdx)
                  return (
                    <tr role="row" key={event.id} className="events-table__row">
                      <td role="cell" className="mono events-table__time">{formatClock(event.timestampMs)}</td>
                      <td role="cell" className="events-table__node">
                        <button
                          type="button"
                          className="events-table__node-btn"
                          onClick={() => onSelectNode(event.nodeId)}
                        >
                          <span
                            className="station-ring station-ring--sm"
                            style={{ borderColor: lineColor }}
                            aria-hidden="true"
                          />
                          {event.nodeId}
                        </button>
                      </td>
                      <td role="cell" className="events-table__status">
                        <span
                          className={`status-badge ${event.status === 'active' ? 'status-badge--active' : 'status-badge--inactive'}`}
                        >
                          <span className="status-badge__dot" aria-hidden="true" />
                          {event.status === 'active' ? 'Activo' : 'Inactivo'}
                        </span>
                      </td>
                      <td role="cell" className="events-table__detail">{describeStatusEvent(statusEvents, index)}</td>
                    </tr>
                  )
                })
              )}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  )
}
