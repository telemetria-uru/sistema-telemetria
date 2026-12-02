// Cliente HTTP para consumir los endpoints REST de api-consulta (#27).

import {
  resolveWindowBounds,
  type NodeSummary,
  type SeriesPoint,
  type TelemetryClient,
  type TimeWindow,
} from '../types/telemetry'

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
        from: bounds.from,
        to: bounds.to,
      })

      const entries = await Promise.all(
        nodeIds.map(async (nodeId): Promise<[string, SeriesPoint[]]> => {
          const url = `${normalizedBase}/nodes/${encodeURIComponent(nodeId)}/metrics?${params.toString()}`
          const response = await fetch(url, { signal })
          if (!response.ok) {
            throw new Error(`Failed to fetch metrics for ${nodeId}: HTTP ${response.status}`)
          }
          const points = (await response.json()) as SeriesPoint[]
          return [nodeId, points]
        }),
      )

      return Object.fromEntries(entries)
    },
  }
}

export const defaultTelemetryClient: TelemetryClient = createHttpTelemetryClient(
  import.meta.env.VITE_API_BASE_URL || DEFAULT_API_BASE,
)
