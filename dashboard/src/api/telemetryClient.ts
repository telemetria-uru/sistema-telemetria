// Cliente HTTP para consumir los endpoints REST de api-consulta (#27).

import {
  resolveWindowBounds,
  type DiskPartitionMetric,
  type LiveSubscriptionHandlers,
  type NamedSeries,
  type NodeDetailData,
  type NodeOverheadSummary,
  type NodeStatus,
  type NodeStatusLogEntry,
  type NodeSummary,
  type OverheadViewData,
  type SeriesPoint,
  type TelemetryClient,
  type TimeWindow,
  type WsLiveMessage,
} from '../types/telemetry'

interface ApiStatusEvent {
  timestampMs: number
  nodeId: string
  status: NodeStatus
  agentVersion?: string
}

const DEFAULT_API_BASE = '/api'

interface RawMetricPoint {
  time?: string
  timestampMs?: number
  measurement?: string
  field: string
  value: number
  tags?: Record<string, string>
}

function parsePointTimestamp(point: RawMetricPoint): number {
  if (typeof point.timestampMs === 'number' && !Number.isNaN(point.timestampMs)) {
    return point.timestampMs
  }
  if (typeof point.time === 'string') {
    return Date.parse(point.time)
  }
  return Number.NaN
}

function formatProtocolLabel(protocol: string): string {
  if (protocol === 'http1') {
    return 'HTTP/1.1'
  }
  if (protocol === 'grpc') {
    return 'gRPC'
  }
  return protocol
}

function toSeriesMap(points: RawMetricPoint[], keyFn: (p: RawMetricPoint) => string): Map<string, SeriesPoint[]> {
  const map = new Map<string, SeriesPoint[]>()
  for (const point of points) {
    const ts = parsePointTimestamp(point)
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
  for (const list of map.values()) {
    list.sort((a, b) => a.timestampMs - b.timestampMs)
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
          const raw = (await response.json()) as RawMetricPoint[]
          const points: SeriesPoint[] = []
          for (const point of raw) {
            const ts = parsePointTimestamp(point)
            if (!Number.isNaN(ts)) {
              points.push({ timestampMs: ts, value: point.value })
            }
          }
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

      // CPU según Tabla 4.9: field=usage_pct con tag core (`total`, `0`, `1`, ...).
      const cpuMap = toSeriesMap(
        cpuRaw.filter((p) => p.field === 'usage_pct' || p.field === 'total_pct' || p.field.startsWith('core_')),
        (p) => {
          if (p.tags?.core) {
            return p.tags.core
          }
          if (p.field === 'total_pct') {
            return 'total'
          }
          if (p.field.startsWith('core_') && p.field.endsWith('_pct')) {
            return p.field.slice(5, -4)
          }
          return 'total'
        },
      )
      const cpu: NamedSeries[] = []
      const totalCpu = cpuMap.get('total')
      if (totalCpu) {
        cpu.push({ id: 'core-total', label: 'total', points: totalCpu, strokeStyle: 'solid' })
      }
      const coreKeys = Array.from(cpuMap.keys())
        .filter((k) => k !== 'total')
        .sort((a, b) => Number(a) - Number(b))
      for (const coreKey of coreKeys) {
        const pts = cpuMap.get(coreKey)
        if (pts && pts.length > 0) {
          cpu.push({
            id: `core-${coreKey}`,
            label: `núcleo ${coreKey}`,
            points: pts,
            strokeStyle: Number(coreKey) % 2 === 0 ? 'dashed' : 'dotted',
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

      // Último uso reportado por cada partición montada (Tabla 4.9: tag `mount`).
      const diskByMount = new Map<string, DiskPartitionMetric>()
      for (const p of diskRaw) {
        const mount = p.tags?.mount ?? p.tags?.mount_point ?? '/'
        const current = diskByMount.get(mount) ?? { mountPoint: mount, usedGb: 0, usedPct: 0 }
        if (p.field === 'used_gb') {
          current.usedGb = p.value
        } else if (p.field === 'used_pct') {
          current.usedPct = p.value
        }
        diskByMount.set(mount, current)
      }

      // Separar latencia por protocolo (`http1`, `grpc`, ...) para no mezclar líneas (#69).
      const reqProtocols = Array.from(
        new Set(reqRaw.map((p) => p.tags?.protocol ?? 'http1')),
      ).sort()
      const latencyMap = toSeriesMap(
        reqRaw.filter((p) => p.field === 'p50_ms' || p.field === 'p95_ms' || p.field === 'p99_ms'),
        (p) => `${p.tags?.protocol ?? 'http1'}:${p.field}`,
      )
      const latency: NamedSeries[] = []
      const latencyFields: ReadonlyArray<{
        field: string
        label: string
        strokeStyle: 'solid' | 'dashed' | 'dotted'
      }> = [
        { field: 'p50_ms', label: 'p50', strokeStyle: 'solid' },
        { field: 'p95_ms', label: 'p95', strokeStyle: 'dashed' },
        { field: 'p99_ms', label: 'p99', strokeStyle: 'dotted' },
      ]
      for (const protocol of reqProtocols) {
        const protoLabel = formatProtocolLabel(protocol)
        for (const lf of latencyFields) {
          const key = `${protocol}:${lf.field}`
          const pts = latencyMap.get(key)
          if (pts && pts.length > 0) {
            latency.push({
              id: key,
              label: `${protoLabel} ${lf.label}`,
              points: pts,
              strokeStyle: lf.strokeStyle,
            })
          }
        }
      }

      const throughputMap = toSeriesMap(
        reqRaw.filter((p) => p.field === 'throughput_rps'),
        (p) => p.tags?.protocol ?? 'http1',
      )
      const throughput: NamedSeries[] = []
      for (const [idx, protocol] of reqProtocols.entries()) {
        const pts = throughputMap.get(protocol)
        if (pts && pts.length > 0) {
          throughput.push({
            id: `throughput-${protocol}`,
            label: formatProtocolLabel(protocol),
            points: pts,
            strokeStyle: idx % 2 === 0 ? 'solid' : 'dashed',
          })
        }
      }

      // Separar tasa de errores por protocolo (#69).
      const errorRateMap = toSeriesMap(
        reqRaw.filter((p) => p.field === 'error_rate_pct'),
        (p) => p.tags?.protocol ?? 'http1',
      )
      const errorRate: NamedSeries[] = []
      const errorColors = ['#b91c1c', '#d97706', '#9333ea']
      for (const [idx, protocol] of reqProtocols.entries()) {
        const pts = errorRateMap.get(protocol)
        if (pts && pts.length > 0) {
          errorRate.push({
            id: `error-${protocol}`,
            label: `${formatProtocolLabel(protocol)} errores`,
            points: pts,
            strokeStyle: idx % 2 === 0 ? 'solid' : 'dashed',
            color: errorColors[idx % errorColors.length],
          })
        }
      }

      // Separar tráfico de red por interfaz (`iface`) (#69).
      const netIfaces = Array.from(
        new Set(netRaw.map((p) => p.tags?.iface ?? 'eth0')),
      ).sort()
      const netSeriesMap = toSeriesMap(
        netRaw.filter((p) => p.field === 'rx_mbps' || p.field === 'tx_mbps'),
        (p) => `${p.tags?.iface ?? 'eth0'}:${p.field}`,
      )
      const network: NamedSeries[] = []
      for (const iface of netIfaces) {
        const rxPts = netSeriesMap.get(`${iface}:rx_mbps`)
        if (rxPts && rxPts.length > 0) {
          network.push({
            id: `${iface}:rx_mbps`,
            label: netIfaces.length > 1 ? `recepción (${iface})` : 'recepción',
            points: rxPts,
            strokeStyle: 'solid',
          })
        }
        const txPts = netSeriesMap.get(`${iface}:tx_mbps`)
        if (txPts && txPts.length > 0) {
          network.push({
            id: `${iface}:tx_mbps`,
            label: netIfaces.length > 1 ? `transmisión (${iface})` : 'transmisión',
            points: txPts,
            strokeStyle: 'dashed',
          })
        }
      }

      const utilByIface = toSeriesMap(
        netRaw.filter((p) => p.field === 'utilization_pct'),
        (p) => p.tags?.iface ?? 'eth0',
      )
      let linkUtilizationPct = 0
      for (const pts of utilByIface.values()) {
        const latest = pts[pts.length - 1]
        if (latest && latest.value > linkUtilizationPct) {
          linkUtilizationPct = latest.value
        }
      }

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
