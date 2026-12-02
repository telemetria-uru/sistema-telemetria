// Estructura principal del dashboard: barra superior, selector de ventana y carga en dos fases (#29).

import { useEffect, useState } from 'react'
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
  const [seriesByNode, setSeriesByNode] = useState<Record<string, SeriesPoint[]>>({})
  const [phase, setPhase] = useState<LoadPhase>('loading-nodes')
  const [errorMessage, setErrorMessage] = useState<string | null>(null)

  // Ruta crítica de renderizado (#29): primero estado y valores actuales; después series históricas.
  useEffect(() => {
    const controller = new AbortController()
    let cancelled = false

    async function loadCriticalPath() {
      try {
        const fetchedNodes = await client.fetchNodes(controller.signal)
        if (cancelled) {
          return
        }

        setNodes(fetchedNodes)
        setErrorMessage(null)
        setPhase('loading-series')

        const nodeIds = fetchedNodes.map((node) => node.nodeId)
        const fetchedSeries = await client.fetchSeries(nodeIds, timeWindow, controller.signal)
        if (cancelled) {
          return
        }

        setSeriesByNode(fetchedSeries)
        setPhase('ready')
      } catch (err) {
        if (cancelled || controller.signal.aborted) {
          return
        }
        const message = err instanceof Error ? err.message : 'Unexpected error loading telemetry'
        setErrorMessage(message)
        setPhase('error')
      }
    }

    void loadCriticalPath()

    return () => {
      cancelled = true
      controller.abort()
    }
  }, [client, timeWindow])

  const activeCount = nodes.filter((node) => node.status === 'active').length
  const inactiveCount = nodes.length - activeCount
  const liveState: LiveConnectionState =
    phase === 'error' ? 'disconnected' : phase === 'loading-nodes' ? 'reconnecting' : 'live'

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
          setPhase('loading-nodes')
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
          <section className="view-panel" role="tabpanel" aria-label="Vista general">
            <h2 className="view-panel__title">Vista general de nodos</h2>
            <p className="view-panel__hint">
              Contenedor preparado para tarjetas de nodos, resumen del sistema y registro de eventos
              (Figura 4.13 · issue #30).
            </p>
          </section>
        )}

        {activeView === 'detail' && (
          <section className="view-panel" role="tabpanel" aria-label="Detalle de nodo">
            <h2 className="view-panel__title">Detalle de nodo</h2>
            <p className="view-panel__hint">
              Contenedor preparado para hardware, rendimiento de red y overhead por nodo (Figura
              4.14 · issue #31).
            </p>
          </section>
        )}

        {activeView === 'overhead' && (
          <section className="view-panel" role="tabpanel" aria-label="Overhead del agente">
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
