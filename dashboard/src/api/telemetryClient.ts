// Cliente HTTP para consumir los endpoints REST de api-consulta (#27).

import {
  resolveWindowBounds,
  type DiskPartitionMetric,
  type LiveSubscriptionHandlers,
  type NamedSeries,
  type NodeDetailData,
  type NodeOverheadSummary,
  type NodeSummary,
  type OverheadViewData,
  type SeriesPoint,
  type TelemetryClient,
  type TimeWindow,
  type WsLiveMessage,
} from '../types/telemetry'

const DEFAULT_API_BASE = '/api'

interface RawMetricPoint {
  time: string
  measurement: string
  field: string
  value: number
  tags?: Record<string, string>
}

function toSeriesMap(points: RawMetricPoint[], keyFn: (p: RawMetricPoint) => string): Map<string, SeriesPoint[]> {
  const map = new Map<string, SeriesPoint[]>()
  for (const point of points) {
    const ts = Date.parse(point.time)
    if (Number.isNaN(ts)) {
      continue
    }
    const key = keyFn(point)
    const list = map.get(key)
    if (list) {
      list.push({ timestampMs: ts, value: point.value })
    } else {
      map.set(key, [{ timestampMs: ts, value: point.value }])
    }
  }
  return map
}

function seriesFromMap(
  map: Map<string, SeriesPoint[]>,
  specs: ReadonlyArray<{
    key: string
    label: string
    strokeStyle?: 'solid' | 'dashed' | 'dotted'
    color?: string
  }>,
): NamedSeries[] {
  return specs
    .map((spec) => ({
      id: spec.key,
      label: spec.label,
      points: map.get(spec.key) ?? [],
      strokeStyle: spec.strokeStyle,
      color: spec.color,
    }))
    .filter((series) => series.points.length > 0)
}

export function createHttpTelemetryClient(baseUrl: string = DEFAULT_API_BASE): TelemetryClient {
  const normalizedBase = baseUrl.replace(/\/+$/, '')

  async function fetchMeasurement(
    nodeId: string,
    measurement: string,
    from: string,
    to: string,
    signal?: AbortSignal,
  ): Promise<RawMetricPoint[]> {
    const params = new URLSearchParams({ var: measurement, from, to })
    const url = `${normalizedBase}/nodes/${encodeURIComponent(nodeId)}/metrics?${params.toString()}`
    const response = await fetch(url, { signal })
    if (!response.ok) {
      throw new Error(`Failed to fetch ${measurement} for ${nodeId}: HTTP ${response.status}`)
    }
    return (await response.json()) as RawMetricPoint[]
  }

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
      const entries = await Promise.all(
        nodeIds.map(async (nodeId): Promise<[string, SeriesPoint[]]> => {
          const raw = await fetchMeasurement(nodeId, 'cpu', bounds.from, bounds.to, signal)
          const totalSeries = toSeriesMap(
            raw.filter((p) => p.field === 'total_pct'),
            () => 'total',
          )
          return [nodeId, totalSeries.get('total') ?? []]
        }),
      )

      return Object.fromEntries(entries)
    },

    async fetchNodeDetail(
      nodeId: string,
      window: TimeWindow,
      signal?: AbortSignal,
    ): Promise<NodeDetailData> {
      const { from, to } = resolveWindowBounds(window)
      const [cpuRaw, loadRaw, memRaw, diskRaw, reqRaw, netRaw, overheadRaw, statusRaw] =
        await Promise.all([
          fetchMeasurement(nodeId, 'cpu', from, to, signal),
          fetchMeasurement(nodeId, 'load', from, to, signal),
          fetchMeasurement(nodeId, 'memory', from, to, signal),
          fetchMeasurement(nodeId, 'disk', from, to, signal),
          fetchMeasurement(nodeId, 'requests', from, to, signal),
          fetchMeasurement(nodeId, 'net', from, to, signal),
          fetchMeasurement(nodeId, 'agent_overhead', from, to, signal),
          fetchMeasurement(nodeId, 'node_status', from, to, signal),
        ])

      const cpuMap = toSeriesMap(cpuRaw, (p) => p.field)
      const cpu: NamedSeries[] = []
      const totalCpu = cpuMap.get('total_pct')
      if (totalCpu) {
        cpu.push({ id: 'total_pct', label: 'total', points: totalCpu, strokeStyle: 'solid' })
      }
      for (const [field, pts] of cpuMap.entries()) {
        if (field.startsWith('core_') && field.endsWith('_pct')) {
          const idx = field.slice(5, -4)
          cpu.push({
            id: field,
            label: `núcleo ${idx}`,
            points: pts,
            strokeStyle: Number(idx) % 2 === 0 ? 'dashed' : 'dotted',
          })
        }
      }

      const loadMap = toSeriesMap(loadRaw, (p) => p.field)
      const load = seriesFromMap(loadMap, [
        { key: 'load1', label: '1 min', strokeStyle: 'solid' },
        { key: 'load5', label: '5 min', strokeStyle: 'dashed' },
        { key: 'load15', label: '15 min', strokeStyle: 'dotted' },
      ])

      const memMap = toSeriesMap(memRaw, (p) => p.field)
      const memory = seriesFromMap(memMap, [
        { key: 'ram_used_mb', label: 'RAM utilizada', strokeStyle: 'solid' },
        { key: 'swap_used_mb', label: 'swap', strokeStyle: 'dashed' },
      ])

      // Último uso reportado por cada partición montada.
      const diskByMount = new Map<string, DiskPartitionMetric>()
      for (const p of diskRaw) {
        const mount = p.tags?.mount_point ?? '/'
        const current = diskByMount.get(mount) ?? { mountPoint: mount, usedGb: 0, usedPct: 0 }
        if (p.field === 'used_gb') {
          current.usedGb = p.value
        } else if (p.field === 'used_pct') {
          current.usedPct = p.value
        }
        diskByMount.set(mount, current)
      }

      const reqFieldMap = toSeriesMap(reqRaw, (p) => p.field)
      const latency = seriesFromMap(reqFieldMap, [
        { key: 'p50_ms', label: 'p50', strokeStyle: 'solid' },
        { key: 'p95_ms', label: 'p95', strokeStyle: 'dashed' },
        { key: 'p99_ms', label: 'p99', strokeStyle: 'dotted' },
      ])

      const throughputMap = toSeriesMap(
        reqRaw.filter((p) => p.field === 'throughput_rps'),
        (p) => p.tags?.protocol ?? 'http1',
      )
      const throughput = seriesFromMap(throughputMap, [
        { key: 'http1', label: 'HTTP/1.1', strokeStyle: 'solid' },
        { key: 'grpc', label: 'gRPC', strokeStyle: 'dashed' },
      ])

      const errorRate = seriesFromMap(reqFieldMap, [
        { key: 'error_rate_pct', label: 'tasa de errores', strokeStyle: 'solid', color: '#b91c1c' },
      ])

      const netMap = toSeriesMap(netRaw, (p) => p.field)
      const network = seriesFromMap(netMap, [
        { key: 'rx_mbps', label: 'recepción', strokeStyle: 'solid' },
        { key: 'tx_mbps', label: 'transmisión', strokeStyle: 'dashed' },
      ])
      const utilPoints = netMap.get('utilization_pct') ?? []
      const linkUtilizationPct = utilPoints[utilPoints.length - 1]?.value ?? 0

      const overheadMap = toSeriesMap(overheadRaw, (p) => p.field)
      const agentCpu = seriesFromMap(overheadMap, [
        { key: 'cpu_pct', label: 'CPU agente', strokeStyle: 'solid' },
      ])
      const agentRam = seriesFromMap(overheadMap, [
        { key: 'rss_mb', label: 'RAM agente', strokeStyle: 'solid' },
      ])
      const agentBandwidth = seriesFromMap(overheadMap, [
        { key: 'telemetry_kbps', label: 'Telemetría', strokeStyle: 'solid' },
      ])

      const statusMap = toSeriesMap(
        statusRaw.filter((p) => p.field === 'active'),
        () => 'active',
      )

      return {
        cpu,
        load,
        memory,
        disks: Array.from(diskByMount.values()),
        latency,
        throughput,
        network,
        linkUtilizationPct,
        errorRate,
        agentCpu,
        agentRam,
        agentBandwidth,
        nodeStatus: statusMap.get('active') ?? [],
      }
    },

    async fetchOverhead(
      nodeIds: string[],
      window: TimeWindow,
      signal?: AbortSignal,
    ): Promise<OverheadViewData> {
      const { from, to } = resolveWindowBounds(window)
      const params = new URLSearchParams({ from, to })

      const summaryResp = await fetch(`${normalizedBase}/overhead?${params.toString()}`, {
        signal,
      })
      if (!summaryResp.ok) {
        throw new Error(`Failed to fetch overhead summaries: HTTP ${summaryResp.status}`)
      }
      const summaries = (await summaryResp.json()) as NodeOverheadSummary[]

      const targetNodes =
        nodeIds.length > 0 ? nodeIds : summaries.map((entry) => entry.nodeId)

      const perNodeRaw = await Promise.all(
        targetNodes.map(async (nodeId) => ({
          nodeId,
          rows: await fetchMeasurement(nodeId, 'agent_overhead', from, to, signal),
        })),
      )

      const styles: ReadonlyArray<'solid' | 'dashed' | 'dotted'> = ['solid', 'dashed', 'dotted']
      const cpuByNode: NamedSeries[] = []
      const ramByNode: NamedSeries[] = []
      const bandwidthByNode: NamedSeries[] = []

      perNodeRaw.forEach(({ nodeId, rows }, idx) => {
        const strokeStyle = styles[idx % styles.length]
        const byField = toSeriesMap(rows, (p) => p.field)
        const cpuPts = byField.get('cpu_pct') ?? []
        const ramPts = byField.get('rss_mb') ?? []
        const bwPts = byField.get('telemetry_kbps') ?? []

        if (cpuPts.length > 0) {
          cpuByNode.push({ id: `${nodeId}-cpu`, label: nodeId, points: cpuPts, strokeStyle })
        }
        if (ramPts.length > 0) {
          ramByNode.push({ id: `${nodeId}-ram`, label: nodeId, points: ramPts, strokeStyle })
        }
        if (bwPts.length > 0) {
          bandwidthByNode.push({ id: `${nodeId}-bw`, label: nodeId, points: bwPts, strokeStyle })
        }
      })

      return { summaries, cpuByNode, ramByNode, bandwidthByNode }
    },

    subscribeLive(handlers: LiveSubscriptionHandlers): () => void {
      if (typeof WebSocket === 'undefined') {
        return () => {}
      }

      const explicitUrl = import.meta.env.VITE_WS_URL as string | undefined
      const wsUrl =
        explicitUrl && explicitUrl.length > 0
          ? explicitUrl
          : `${window.location.protocol === 'https:' ? 'wss:' : 'ws:'}//${window.location.host}/ws/live`

      let closed = false
      let socket: WebSocket | null = null
      let retryTimer: ReturnType<typeof setTimeout> | null = null
      let backoffMs = 1_000

      const connect = () => {
        if (closed) {
          return
        }
        handlers.onStateChange('reconnecting')
        socket = new WebSocket(wsUrl)

        socket.onopen = () => {
          backoffMs = 1_000
          handlers.onStateChange('live')
        }

        socket.onmessage = (event: MessageEvent<string>) => {
          try {
            const parsed = JSON.parse(event.data) as WsLiveMessage
            if (parsed && typeof parsed.nodeId === 'string') {
              handlers.onMessage(parsed)
            }
          } catch {
            // Ignora tramas malformadas sin interrumpir la sesión en vivo.
          }
        }

        socket.onclose = () => {
          if (closed) {
            return
          }
          handlers.onStateChange('disconnected')
          retryTimer = setTimeout(() => {
            backoffMs = Math.min(15_000, backoffMs * 2)
            connect()
          }, backoffMs)
        }

        socket.onerror = () => {
          socket?.close()
        }
      }

      connect()

      return () => {
        closed = true
        if (retryTimer !== null) {
          clearTimeout(retryTimer)
        }
        socket?.close()
      }
    },
  }
}

export const defaultTelemetryClient: TelemetryClient = createHttpTelemetryClient(
  import.meta.env.VITE_API_BASE_URL || DEFAULT_API_BASE,
)
