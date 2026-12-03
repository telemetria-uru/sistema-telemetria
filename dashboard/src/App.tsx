// Estructura principal del dashboard: barra superior, selector de ventana y carga en dos fases (#29).

import { useEffect, useMemo, useState } from 'react'
import { defaultTelemetryClient } from './api/telemetryClient'
import { TopBar } from './components/TopBar'
import type {
  DashboardView,
  LiveConnectionState,
  NodeSummary,
  SeriesPoint,
  TelemetryClient,
  TimeWindow,
} from './types/telemetry'

interface AppProps {
  client?: TelemetryClient
}

type LoadPhase = 'loading-nodes' | 'loading-series' | 'ready' | 'error'

function formatWindowLabel(window: TimeWindow): string {
  if (window.preset === 'custom') {
    return `${window.from} -> ${window.to}`
  }
  const labels: Record<'5m' | '1h' | '24h', string> = {
    '5m': '5 min',
    '1h': '1 h',
    '24h': '24 h',
  }
  return labels[window.preset]
}

export function App({ client = defaultTelemetryClient }: AppProps) {
  const [activeView, setActiveView] = useState<DashboardView>('overview')
  const [timeWindow, setTimeWindow] = useState<TimeWindow>({ preset: '5m' })
  const [nodes, setNodes] = useState<NodeSummary[]>([])
  const [nodesLoaded, setNodesLoaded] = useState(false)
  const [seriesByNode, setSeriesByNode] = useState<Record<string, SeriesPoint[]>>({})
  const [phase, setPhase] = useState<LoadPhase>('loading-nodes')
  const [errorMessage, setErrorMessage] = useState<string | null>(null)

  // Fase 1 de la ruta crítica (#29): estado y valores actuales de los nodos (una sola vez al montar).
  useEffect(() => {
    const controller = new AbortController()
    let cancelled = false

    async function loadNodes() {
      try {
        const fetchedNodes = await client.fetchNodes(controller.signal)
        if (cancelled) {
          return
        }

        setNodes(fetchedNodes)
        setNodesLoaded(true)
        setErrorMessage(null)
        setPhase('loading-series')
      } catch (err) {
        if (cancelled || controller.signal.aborted) {
          return
        }
        const message = err instanceof Error ? err.message : 'Unexpected error loading telemetry'
        setErrorMessage(message)
        setPhase('error')
      }
    }

    void loadNodes()

    return () => {
      cancelled = true
      controller.abort()
    }
  }, [client])

  const nodeIdsKey = useMemo(
    () =>
      nodes
        .map((node) => node.nodeId)
        .sort()
        .join(','),
    [nodes],
  )

  // Fase 2 de la ruta crítica: series históricas para la ventana seleccionada sin reconsultar /api/nodes.
  useEffect(() => {
    if (!nodesLoaded) {
      return
    }
    const controller = new AbortController()
    let cancelled = false
    const nodeIds = nodeIdsKey ? nodeIdsKey.split(',') : []

    async function loadSeries() {
      try {
        const fetchedSeries = await client.fetchSeries(nodeIds, timeWindow, controller.signal)
        if (cancelled) {
          return
        }
        setSeriesByNode(fetchedSeries)
        setPhase('ready')
      } catch {
        if (cancelled || controller.signal.aborted) {
          return
        }
        // Mantener los nodos ya cargados si falla la descarga de series.
        setPhase('ready')
      }
    }

    void loadSeries()

    return () => {
      cancelled = true
      controller.abort()
    }
  }, [client, nodesLoaded, nodeIdsKey, timeWindow])

  const activeCount = nodes.filter((node) => node.status === 'active').length
  const inactiveCount = nodes.length - activeCount
  // Sin WebSocket activo en esta fase (#29), el indicador permanece en estado neutro.
  const liveState: LiveConnectionState = 'idle'

  const seriesPointsCount = Object.values(seriesByNode).reduce(
    (acc, points) => acc + points.length,
    0,
  )

  return (
    <div className="app-shell">
      <TopBar
        activeView={activeView}
        onSelectView={setActiveView}
        timeWindow={timeWindow}
        onChangeTimeWindow={(nextWindow) => {
          if (nodesLoaded) {
            setPhase('loading-series')
          }
          setTimeWindow(nextWindow)
        }}
        liveState={liveState}
      />

      <main className="app-main">
        <section className="status-bar" aria-label="Estado de los nodos">
          <span className="status-bar__summary">
            Estado de los nodos · {activeCount} activos · {inactiveCount} inactivos
          </span>
          {errorMessage ? (
            <span className="status-bar__error" role="alert">
              Sin datos del servidor ({errorMessage})
            </span>
          ) : (
            <span className="status-bar__meta" data-testid="load-phase">
              Ventana: {formatWindowLabel(timeWindow)} ·{' '}
              {phase === 'loading-nodes' && 'Cargando estado actual…'}
              {phase === 'loading-series' && 'Estado cargado · cargando series…'}
              {phase === 'ready' && `Series listas (${seriesPointsCount} puntos)`}
            </span>
          )}
        </section>

        {activeView === 'overview' && (
          <section className="view-panel" aria-label="Vista general">
            <h2 className="view-panel__title">Vista general de nodos</h2>
            <p className="view-panel__hint">
              Contenedor preparado para tarjetas de nodos, resumen del sistema y registro de eventos
              (Figura 4.13 · issue #30).
            </p>
          </section>
        )}

        {activeView === 'detail' && (
          <section className="view-panel" aria-label="Detalle de nodo">
            <h2 className="view-panel__title">Detalle de nodo</h2>
            <p className="view-panel__hint">
              Contenedor preparado para hardware, rendimiento de red y overhead por nodo (Figura
              4.14 · issue #31).
            </p>
          </section>
        )}

        {activeView === 'overhead' && (
          <section className="view-panel" aria-label="Overhead del agente">
            <h2 className="view-panel__title">Overhead del agente</h2>
            <p className="view-panel__hint">
              Contenedor preparado para la tabla de cumplimiento p95 y gráficos frente a los
              umbrales de la Tabla 4.2 (Figura 4.15 · issue #32).
            </p>
          </section>
        )}
      </main>
    </div>
  )
}
