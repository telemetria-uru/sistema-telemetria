// Estructura principal del dashboard: barra superior, selector de ventana y vistas (#29 y #30).

import { useEffect, useMemo, useState } from 'react'
import { defaultTelemetryClient } from './api/telemetryClient'
import { NodeDetailView } from './components/NodeDetailView'
import { OverheadView } from './components/OverheadView'
import { OverviewView } from './components/OverviewView'
import { TopBar } from './components/TopBar'
import type {
  DashboardView,
  LiveConnectionState,
  NodeDetailData,
  NodeStatusLogEntry,
  NodeSummary,
  OverheadViewData,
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

// Ventana fija de 5 min para los mini-gráficos de CPU en la vista general (Figura 4.13).
const OVERVIEW_SPARKLINE_WINDOW: TimeWindow = { preset: '5m' }

export function App({ client = defaultTelemetryClient }: AppProps) {
  const [activeView, setActiveView] = useState<DashboardView>('overview')
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null)
  const [timeWindow, setTimeWindow] = useState<TimeWindow>({ preset: '5m' })
  const [nodes, setNodes] = useState<NodeSummary[]>([])
  const [nodesLoaded, setNodesLoaded] = useState(false)
  const [seriesByNode, setSeriesByNode] = useState<Record<string, SeriesPoint[]>>({})
  const [nodeDetail, setNodeDetail] = useState<NodeDetailData | null>(null)
  const [detailLoading, setDetailLoading] = useState(false)
  const [overheadData, setOverheadData] = useState<OverheadViewData | null>(null)
  const [overheadLoading, setOverheadLoading] = useState(false)
  const [statusEvents, setStatusEvents] = useState<NodeStatusLogEntry[]>([])
  const [phase, setPhase] = useState<LoadPhase>('loading-nodes')
  const [errorMessage, setErrorMessage] = useState<string | null>(null)

  // Fase 1 de la ruta crítica (#29): estado actual de los nodos y eventos reales de node_status.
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
        setSelectedNodeId((prev) => prev ?? fetchedNodes[0]?.nodeId ?? null)
        setNodesLoaded(true)
        setErrorMessage(null)
        setPhase('loading-series')

        // Carga el historial real de transiciones desde /api/events sin bloquear las tarjetas.
        try {
          const events = await client.fetchStatusEvents(controller.signal)
          if (!cancelled) {
            setStatusEvents(events)
          }
        } catch {
          // Si /api/events falla temporalmente, conservar las tarjetas ya renderizadas.
        }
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

  // Fase 2 de la ruta crítica: mini-gráficos de CPU siempre sobre los últimos 5 min (Figura 4.13).
  useEffect(() => {
    if (!nodesLoaded) {
      return
    }
    const controller = new AbortController()
    let cancelled = false
    const nodeIds = nodeIdsKey ? nodeIdsKey.split(',') : []

    async function loadSeries() {
      try {
        const fetchedSeries = await client.fetchSeries(
          nodeIds,
          OVERVIEW_SPARKLINE_WINDOW,
          controller.signal,
        )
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
  }, [client, nodesLoaded, nodeIdsKey])

  // Carga las 3 subdimensiones del nodo seleccionado al estar en la vista de detalle (#31).
  useEffect(() => {
    if (activeView !== 'detail' || !selectedNodeId || !client.fetchNodeDetail) {
      return
    }

    const controller = new AbortController()
    let cancelled = false
    const fetchDetail = client.fetchNodeDetail

    async function loadDetail() {
      setDetailLoading(true)
      try {
        const data = await fetchDetail(selectedNodeId!, timeWindow, controller.signal)
        if (!cancelled) {
          setNodeDetail(data)
        }
      } catch {
        if (!cancelled) {
          setNodeDetail(null)
        }
      } finally {
        if (!cancelled) {
          setDetailLoading(false)
        }
      }
    }

    void loadDetail()

    return () => {
      cancelled = true
      controller.abort()
    }
  }, [activeView, selectedNodeId, timeWindow, client])

  // Carga el resumen de overhead y series comparativas por nodo al abrir la vista #32.
  useEffect(() => {
    if (activeView !== 'overhead' || !client.fetchOverhead) {
      return
    }

    const controller = new AbortController()
    let cancelled = false
    const fetchOverhead = client.fetchOverhead
    const nodeIds = nodes.map((node) => node.nodeId)

    async function loadOverhead() {
      setOverheadLoading(true)
      try {
        const data = await fetchOverhead(nodeIds, timeWindow, controller.signal)
        if (!cancelled) {
          setOverheadData(data)
        }
      } catch {
        if (!cancelled) {
          setOverheadData(null)
        }
      } finally {
        if (!cancelled) {
          setOverheadLoading(false)
        }
      }
    }

    void loadOverhead()

    return () => {
      cancelled = true
      controller.abort()
    }
  }, [activeView, nodes, timeWindow, client])

  const activeCount = nodes.filter((node) => node.status === 'active').length
  const inactiveCount = nodes.length - activeCount
  // Sin WebSocket activo en esta fase (#29), el indicador permanece en estado neutro.
  const liveState: LiveConnectionState = 'idle'

  const seriesPointsCount = Object.values(seriesByNode).reduce(
    (acc, points) => acc + points.length,
    0,
  )

  const handleOpenNodeDetail = (nodeId: string) => {
    setSelectedNodeId(nodeId)
    setActiveView('detail')
  }

  return (
    <div className="app-shell">
      <TopBar
        activeView={activeView}
        onSelectView={setActiveView}
        timeWindow={timeWindow}
        onChangeTimeWindow={setTimeWindow}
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
          <OverviewView
            nodes={nodes}
            seriesByNode={seriesByNode}
            statusEvents={statusEvents}
            onSelectNode={handleOpenNodeDetail}
          />
        )}

        {activeView === 'detail' && (
          <NodeDetailView
            nodes={nodes}
            selectedNodeId={selectedNodeId}
            onSelectNode={setSelectedNodeId}
            detail={nodeDetail}
            loading={detailLoading}
            timeWindow={timeWindow}
          />
        )}

        {activeView === 'overhead' && (
          <OverheadView
            windowLabel={formatWindowLabel(timeWindow)}
            data={overheadData}
            loading={overheadLoading}
          />
        )}
      </main>
    </div>
  )
}
