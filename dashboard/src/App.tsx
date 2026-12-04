// Estructura principal del dashboard: barra superior, selector de ventana y vistas (#29 y #30).

import { useEffect, useMemo, useRef, useState } from 'react'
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
const OVERVIEW_SPARKLINE_MS = 5 * 60 * 1000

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
  const [wsState, setWsState] = useState<LiveConnectionState | null>(null)
  const [reloadToken, setReloadToken] = useState(0)
  const [errorMessage, setErrorMessage] = useState<string | null>(null)
  const lastMetricTsByNodeRef = useRef<Map<string, number>>(new Map())
  const prevWsStateRef = useRef<LiveConnectionState | null>(null)

  // Fase 1 de la ruta crítica (#29): estado actual de los nodos y eventos reales de node_status.
  // También se vuelve a ejecutar al reconectar el WebSocket para sincronizar cambios perdidos (#72).
  useEffect(() => {
    const controller = new AbortController()
    let cancelled = false

    async function loadNodes() {
      try {
        const fetchedNodes = await client.fetchNodes(controller.signal)
        if (cancelled) {
          return
        }

        for (const node of fetchedNodes) {
          if (node.lastHeartbeatMs > 0) {
            const prevTs = lastMetricTsByNodeRef.current.get(node.nodeId) ?? 0
            if (node.lastHeartbeatMs > prevTs) {
              lastMetricTsByNodeRef.current.set(node.nodeId, node.lastHeartbeatMs)
            }
          }
        }

        setNodes(fetchedNodes)
        setSelectedNodeId((prev) => prev ?? fetchedNodes[0]?.nodeId ?? null)
        setNodesLoaded(true)
        setErrorMessage(null)
        setPhase((prev) => (prev === 'ready' ? 'ready' : 'loading-series'))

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
  }, [client, reloadToken])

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
  // Depende solo de nodeIdsKey (identificadores estables) para no cancelarse con métricas en vivo (#72).
  useEffect(() => {
    if (activeView !== 'overhead' || !client.fetchOverhead) {
      return
    }

    const controller = new AbortController()
    let cancelled = false
    const fetchOverhead = client.fetchOverhead
    const nodeIds = nodeIdsKey ? nodeIdsKey.split(',') : []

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
  }, [activeView, nodeIdsKey, timeWindow, client])

  // Suscripción en vivo a /ws/live para actualizar tarjetas, series y eventos en tiempo real.
  useEffect(() => {
    if (!client.subscribeLive) {
      return
    }

    return client.subscribeLive({
      onStateChange: (nextState) => {
        const prev = prevWsStateRef.current
        prevWsStateRef.current = nextState
        setWsState(nextState)
        // Al recuperar la conexión WebSocket, recargar /api/nodes y /api/events (#72).
        if (nextState === 'live' && (prev === 'reconnecting' || prev === 'disconnected')) {
          setReloadToken((token) => token + 1)
        }
      },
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
            },
            ...prev.slice(0, 49),
          ])
          return
        }

        // Ignorar muestras atrasadas (p. ej. búfer reenviado tras reconexión del agente) (#72).
        const prevTs = lastMetricTsByNodeRef.current.get(message.nodeId)
        if (prevTs !== undefined && message.timestampMs < prevTs) {
          return
        }
        lastMetricTsByNodeRef.current.set(message.nodeId, message.timestampMs)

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
              lastHeartbeatMs: Math.max(n.lastHeartbeatMs, message.timestampMs),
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
          const cutoffMs = message.timestampMs - OVERVIEW_SPARKLINE_MS
          setSeriesByNode((prev) => {
            const existing = (prev[message.nodeId] ?? []).filter((pt) => pt.timestampMs >= cutoffMs)
            return {
              ...prev,
              [message.nodeId]: [...existing.slice(-299), cpuPoint],
            }
          })
        }
      },
    })
  }, [client])

  const inactiveNodes = nodes.filter((node) => node.status !== 'active')
  // El estado en vivo proviene exclusivamente del WebSocket; sin suscripción permanece neutro.
  const liveState: LiveConnectionState = wsState ?? 'idle'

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
        <section className="fleet" aria-label="Estado de los nodos">
          {nodes.length > 0 && (
            <p className="fleet__headline">
              {inactiveNodes.length === 0
                ? `${nodes.length} ${nodes.length === 1 ? 'nodo activo' : 'nodos activos'}`
                : `${nodes.length - inactiveNodes.length} de ${nodes.length} nodos activos`}
            </p>
          )}
          {inactiveNodes.length > 0 && (
            <p className="fleet__alert">
              Sin latidos: {inactiveNodes.map((node) => node.nodeId).join(', ')}
            </p>
          )}
          {timeWindow.preset === 'custom' && (
            <p className="fleet__range">Rango: {formatWindowLabel(timeWindow)}</p>
          )}
          {errorMessage ? (
            <p className="fleet__alert" role="alert">
              Sin datos del servidor ({errorMessage})
            </p>
          ) : (
            // Al terminar la carga, el aviso queda solo para los lectores de pantalla.
            <p
              className={phase === 'ready' ? 'visually-hidden' : 'fleet__loading'}
              role="status"
              data-testid="load-phase"
            >
              {phase === 'loading-nodes' && 'Cargando nodos…'}
              {phase === 'loading-series' && 'Cargando series…'}
              {phase === 'ready' && 'Series listas'}
            </p>
          )}
        </section>

        {activeView === 'overview' && (nodes.length > 0 || phase === 'ready') && (
          <OverviewView
            nodes={nodes}
            seriesByNode={seriesByNode}
            statusEvents={statusEvents}
            liveState={liveState}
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
