// Estructura principal del dashboard: barra superior, selector de ventana y vistas (#29 y #30).

import { useEffect, useState } from 'react'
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

// Genera el registro inicial de eventos a partir del estado reportado por /api/nodes.
function buildInitialEvents(nodes: NodeSummary[]): NodeStatusLogEntry[] {
  return nodes
    .map((node) => ({
      id: `${node.nodeId}-${node.status}-${node.lastHeartbeatMs}`,
      timestampMs: node.lastHeartbeatMs,
      nodeId: node.nodeId,
      status: node.status,
      detail:
        node.status === 'active'
          ? 'Registro inicial del nodo'
          : 'Sin latidos durante 15 s (3 latidos perdidos)',
    }))
    .sort((a, b) => b.timestampMs - a.timestampMs)
}

export function App({ client = defaultTelemetryClient }: AppProps) {
  const [activeView, setActiveView] = useState<DashboardView>('overview')
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null)
  const [timeWindow, setTimeWindow] = useState<TimeWindow>({ preset: '5m' })
  const [nodes, setNodes] = useState<NodeSummary[]>([])
  const [seriesByNode, setSeriesByNode] = useState<Record<string, SeriesPoint[]>>({})
  const [nodeDetail, setNodeDetail] = useState<NodeDetailData | null>(null)
  const [detailLoading, setDetailLoading] = useState(false)
  const [overheadData, setOverheadData] = useState<OverheadViewData | null>(null)
  const [overheadLoading, setOverheadLoading] = useState(false)
  const [statusEvents, setStatusEvents] = useState<NodeStatusLogEntry[]>([])
  const [phase, setPhase] = useState<LoadPhase>('loading-nodes')
  const [wsState, setWsState] = useState<LiveConnectionState | null>(null)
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
        setStatusEvents(buildInitialEvents(fetchedNodes))
        setSelectedNodeId((prev) => prev ?? fetchedNodes[0]?.nodeId ?? null)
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

  // Suscripción en vivo a /ws/live para actualizar tarjetas, series y eventos en tiempo real.
  useEffect(() => {
    if (!client.subscribeLive) {
      return
    }

    return client.subscribeLive({
      onStateChange: setWsState,
      onMessage: (message) => {
        if (message.type === 'statusEvent') {
          setNodes((prev) => {
            const exists = prev.some((n) => n.nodeId === message.nodeId)
            if (!exists) {
              return [
                ...prev,
                {
                  nodeId: message.nodeId,
                  status: message.status,
                  lastHeartbeatMs: message.lastHeartbeatMs || message.timestampMs,
                  agentVersion: message.agentVersion,
                  cpuPct: 0,
                  ramUsedMb: 0,
                  ramUsedPct: 0,
                  throughputRps: 0,
                  p95LatencyMs: null,
                  errorRatePct: 0,
                },
              ]
            }
            return prev.map((n) =>
              n.nodeId === message.nodeId
                ? {
                    ...n,
                    status: message.status,
                    lastHeartbeatMs: message.lastHeartbeatMs || message.timestampMs,
                    agentVersion: message.agentVersion || n.agentVersion,
                  }
                : n,
            )
          })

          setStatusEvents((prev) => [
            {
              id: `${message.nodeId}-${message.status}-${message.timestampMs}`,
              timestampMs: message.timestampMs,
              nodeId: message.nodeId,
              status: message.status,
              detail:
                message.status === 'active'
                  ? 'Latido recibido (en vivo)'
                  : 'Sin latidos durante 15 s (3 latidos perdidos)',
            },
            ...prev.slice(0, 49),
          ])
          return
        }

        const { metrics } = message
        setNodes((prev) =>
          prev.map((n) => {
            if (n.nodeId !== message.nodeId) {
              return n
            }
            const reqs = metrics.requests ?? []
            const throughputRps =
              reqs.length > 0
                ? reqs.reduce((sum, r) => sum + r.throughputRps, 0)
                : n.throughputRps
            const p95Values = reqs
              .map((r) => r.p95Ms)
              .filter((v): v is number => typeof v === 'number')
            const p95LatencyMs =
              p95Values.length > 0 ? Math.max(...p95Values) : n.p95LatencyMs
            const errorRatePct =
              reqs.length > 0
                ? Math.max(...reqs.map((r) => r.errorRatePct))
                : n.errorRatePct

            return {
              ...n,
              cpuPct: metrics.cpu ? metrics.cpu.totalPct : n.cpuPct,
              ramUsedMb: metrics.memory ? metrics.memory.ramUsedMb : n.ramUsedMb,
              ramUsedPct: metrics.memory ? metrics.memory.ramUsedPct : n.ramUsedPct,
              throughputRps,
              p95LatencyMs,
              errorRatePct,
              telemetryKbps: metrics.overhead
                ? metrics.overhead.telemetryKbps
                : n.telemetryKbps,
            }
          }),
        )

        if (metrics.cpu) {
          const cpuPoint: SeriesPoint = {
            timestampMs: message.timestampMs,
            value: metrics.cpu.totalPct,
          }
          setSeriesByNode((prev) => ({
            ...prev,
            [message.nodeId]: [...(prev[message.nodeId] ?? []).slice(-299), cpuPoint],
          }))
        }
      },
    })
  }, [client])

  const activeCount = nodes.filter((node) => node.status === 'active').length
  const inactiveCount = nodes.length - activeCount
  const liveState: LiveConnectionState =
    wsState ?? (phase === 'error' ? 'disconnected' : phase === 'loading-nodes' ? 'reconnecting' : 'live')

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
