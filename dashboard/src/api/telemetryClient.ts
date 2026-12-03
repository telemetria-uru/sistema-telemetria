// Cliente HTTP para consumir los endpoints REST de api-consulta (#27).

import {
  resolveWindowBounds,
  type NodeStatus,
  type NodeStatusLogEntry,
  type NodeSummary,
  type SeriesPoint,
  type TelemetryClient,
  type TimeWindow,
} from '../types/telemetry'

interface ApiStatusEvent {
  timestampMs: number
  nodeId: string
  status: NodeStatus
  agentVersion?: string
}

const DEFAULT_API_BASE = '/api'

export function createHttpTelemetryClient(baseUrl: string = DEFAULT_API_BASE): TelemetryClient {
  const normalizedBase = baseUrl.replace(/\/+$/, '')

  return {
    async fetchNodes(signal?: AbortSignal): Promise<NodeSummary[]> {
      const response = await fetch(`${normalizedBase}/nodes`, { signal })
      if (!response.ok) {
        throw new Error(`Failed to fetch nodes: HTTP ${response.status}`)
      }
      return (await response.json()) as NodeSummary[]
    },

    async fetchSeries(
      nodeIds: string[],
      window: TimeWindow,
      signal?: AbortSignal,
    ): Promise<Record<string, SeriesPoint[]>> {
      if (nodeIds.length === 0) {
        return {}
      }

      const bounds = resolveWindowBounds(window)
      const params = new URLSearchParams({
        var: 'cpu',
        field: 'usage_pct',
        core: 'total',
        from: bounds.from,
        to: bounds.to,
      })

      // Usa Promise.allSettled para que el fallo de un nodo no descarte las series de los demás.
      const results = await Promise.allSettled(
        nodeIds.map(async (nodeId): Promise<[string, SeriesPoint[]]> => {
          const url = `${normalizedBase}/nodes/${encodeURIComponent(nodeId)}/metrics?${params.toString()}`
          const response = await fetch(url, { signal })
          if (!response.ok) {
            throw new Error(`Failed to fetch metrics for ${nodeId}: HTTP ${response.status}`)
          }
          const raw = (await response.json()) as Array<{ timestampMs: number; value: number }>
          const points: SeriesPoint[] = raw.map((point) => ({
            timestampMs: point.timestampMs,
            value: point.value,
          }))
          return [nodeId, points]
        }),
      )

      if (signal?.aborted) {
        throw new DOMException('Aborted', 'AbortError')
      }

      const entries: Array<[string, SeriesPoint[]]> = []
      for (const result of results) {
        if (result.status === 'fulfilled') {
          entries.push(result.value)
        }
      }

      return Object.fromEntries(entries)
    },

    async fetchStatusEvents(signal?: AbortSignal): Promise<NodeStatusLogEntry[]> {
      const response = await fetch(`${normalizedBase}/events?from=-24h`, { signal })
      if (!response.ok) {
        throw new Error(`Failed to fetch status events: HTTP ${response.status}`)
      }
      const raw = (await response.json()) as ApiStatusEvent[]
      return raw.map((ev) => ({
        id: `${ev.nodeId}-${ev.status}-${ev.timestampMs}`,
        timestampMs: ev.timestampMs,
        nodeId: ev.nodeId,
        status: ev.status,
        detail:
          ev.status === 'active'
            ? ev.agentVersion
              ? `Nodo activo (agente v${ev.agentVersion})`
              : 'Nodo activo'
            : 'Sin latidos (marcado inactivo)',
      }))
    },
  }
}

export const defaultTelemetryClient: TelemetryClient = createHttpTelemetryClient(
  import.meta.env.VITE_API_BASE_URL || DEFAULT_API_BASE,
)
