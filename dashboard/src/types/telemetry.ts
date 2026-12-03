// Tipos de dominio del dashboard alineados con api-consulta (#27 y #28) y las Figuras 4.13-4.15.

export type DashboardView = 'overview' | 'detail' | 'overhead'

export type TimePreset = '5m' | '1h' | '24h' | 'custom'

export type TimeWindow =
  | { preset: '5m' | '1h' | '24h' }
  | { preset: 'custom'; from: string; to: string }

export type LiveConnectionState = 'live' | 'reconnecting' | 'disconnected' | 'idle'

export type NodeStatus = 'active' | 'inactive'

export interface NodeSummary {
  nodeId: string
  status: NodeStatus
  lastHeartbeatMs: number
  agentVersion: string
  cpuPct: number
  ramUsedMb: number
  ramUsedPct: number
  throughputRps: number
  p95LatencyMs: number | null
  errorRatePct: number
  telemetryKbps?: number
}

export interface NodeStatusLogEntry {
  id: string
  timestampMs: number
  nodeId: string
  status: NodeStatus
  detail: string
}

export interface SeriesPoint {
  timestampMs: number
  value: number
}

export interface NamedSeries {
  id: string
  label: string
  points: SeriesPoint[]
  strokeStyle?: 'solid' | 'dashed' | 'dotted'
  color?: string
}

export interface DiskPartitionMetric {
  mountPoint: string
  usedGb: number
  usedPct: number
}

export interface NodeDetailData {
  cpu: NamedSeries[]
  load: NamedSeries[]
  memory: NamedSeries[]
  disks: DiskPartitionMetric[]
  latency: NamedSeries[]
  throughput: NamedSeries[]
  network: NamedSeries[]
  linkUtilizationPct: number
  errorRate: NamedSeries[]
  agentCpu: NamedSeries[]
  agentRam: NamedSeries[]
  agentBandwidth: NamedSeries[]
  nodeStatus: SeriesPoint[]
}

export interface NodeOverheadSummary {
  nodeId: string
  cpuMeanPct: number
  cpuP95Pct: number
  ramMeanMb: number
  ramP95Mb: number
  telemetryMeanKbps: number
  telemetryP95Kbps: number
  samples: number
}

export interface OverheadViewData {
  summaries: NodeOverheadSummary[]
  cpuByNode: NamedSeries[]
  ramByNode: NamedSeries[]
  bandwidthByNode: NamedSeries[]
}

// Mensaje JSON emitido por api-consulta en /ws/live (server/src/live_hub.rs).
export type WsLiveMessage =
  | {
      type: 'metrics'
      nodeId: string
      timestampMs: number
      metrics: {
        cpu?: { totalPct: number; perCorePct: number[] }
        memory?: { ramUsedMb: number; ramUsedPct: number; swapUsedMb?: number }
        requests?: Array<{
          protocol: string
          p50Ms?: number
          p95Ms?: number
          p99Ms?: number
          throughputRps: number
          errorRatePct: number
        }>
        overhead?: { cpuPct: number; rssMb: number; telemetryKbps: number }
      }
    }
  | {
      type: 'statusEvent'
      nodeId: string
      timestampMs: number
      status: NodeStatus
      lastHeartbeatMs: number
      agentVersion: string
    }

export interface LiveSubscriptionHandlers {
  onMessage: (message: WsLiveMessage) => void
  onStateChange: (state: LiveConnectionState) => void
}

export interface TimeBounds {
  from: string
  to: string
}

export interface TelemetryClient {
  // Fase 1 de la ruta crítica: estado y valores actuales de los nodos.
  fetchNodes(signal?: AbortSignal): Promise<NodeSummary[]>
  // Fase 2 de la ruta crítica: series históricas de CPU (ventana fija de 5 min en vista general).
  fetchSeries(
    nodeIds: string[],
    window: TimeWindow,
    signal?: AbortSignal,
  ): Promise<Record<string, SeriesPoint[]>>
  // Historial real de transiciones de estado desde la medición `node_status` (/api/events).
  fetchStatusEvents(signal?: AbortSignal): Promise<NodeStatusLogEntry[]>
  // Detalle completo de un nodo por las tres subdimensiones de la Tabla 4.1 (#31).
  fetchNodeDetail?(
    nodeId: string,
    window: TimeWindow,
    signal?: AbortSignal,
  ): Promise<NodeDetailData>
  // Resumen de overhead (media y p95) y series comparativas por nodo (#32).
  fetchOverhead?(
    nodeIds: string[],
    window: TimeWindow,
    signal?: AbortSignal,
  ): Promise<OverheadViewData>
  // Suscripción en tiempo real a /ws/live con reconexión automática.
  subscribeLive?(handlers: LiveSubscriptionHandlers): () => void
}

const PRESET_DURATION_MS: Record<'5m' | '1h' | '24h', number> = {
  '5m': 5 * 60 * 1000,
  '1h': 60 * 60 * 1000,
  '24h': 24 * 60 * 60 * 1000,
}

// Convierte una ventana relativa o personalizada en marcas ISO-8601 para las consultas REST.
export function resolveWindowBounds(window: TimeWindow, nowMs: number = Date.now()): TimeBounds {
  if (window.preset === 'custom') {
    return {
      from: new Date(window.from).toISOString(),
      to: new Date(window.to).toISOString(),
    }
  }

  const durationMs = PRESET_DURATION_MS[window.preset]
  return {
    from: new Date(nowMs - durationMs).toISOString(),
    to: new Date(nowMs).toISOString(),
  }
}
