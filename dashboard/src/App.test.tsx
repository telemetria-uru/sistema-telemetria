import { cleanup, configure, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { createHttpTelemetryClient } from './api/telemetryClient'
import { App } from './App'
import { MultiSeriesChart } from './components/MultiSeriesChart'
import type {
  LiveSubscriptionHandlers,
  NodeDetailData,
  NodeSummary,
  OverheadViewData,
  SeriesPoint,
  TelemetryClient,
} from './types/telemetry'

// Las máquinas del CI pueden tardar más de 1 s (el límite por defecto) en el primer renderizado.
configure({ asyncUtilTimeout: 5_000 })

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

const SAMPLE_NODES: NodeSummary[] = [
  {
    nodeId: 'nodo-1',
    status: 'active',
    lastHeartbeatMs: 1_700_000_000_000,
    agentVersion: '0.1.0',
    cpuPct: 24.5,
    ramUsedMb: 2048,
    ramUsedPct: 50,
    throughputRps: 310,
    p95LatencyMs: 12.4,
    errorRatePct: 0.2,
    telemetryKbps: 14.5,
  },
  {
    nodeId: 'nodo-2',
    status: 'inactive',
    lastHeartbeatMs: 1_699_999_980_000,
    agentVersion: '0.1.0',
    cpuPct: 0,
    ramUsedMb: 0,
    ramUsedPct: 0,
    throughputRps: 0,
    p95LatencyMs: null,
    errorRatePct: 0,
    telemetryKbps: 0,
  },
]

const SAMPLE_DETAIL: NodeDetailData = {
  cpu: [
    {
      id: 'total_pct',
      label: 'total',
      points: [
        { timestampMs: 1_699_999_990_000, value: 22 },
        { timestampMs: 1_700_000_000_000, value: 24.5 },
      ],
    },
  ],
  load: [
    {
      id: 'load1',
      label: '1 min',
      points: [{ timestampMs: 1_700_000_000_000, value: 0.8 }],
    },
  ],
  memory: [
    {
      id: 'ram_used_mb',
      label: 'RAM utilizada',
      points: [{ timestampMs: 1_700_000_000_000, value: 2048 }],
    },
  ],
  disks: [{ mountPoint: '/', usedGb: 42.3, usedPct: 54.2 }],
  latency: [
    {
      id: 'p95_ms',
      label: 'p95',
      points: [{ timestampMs: 1_700_000_000_000, value: 12.4 }],
    },
  ],
  throughput: [
    {
      id: 'http1',
      label: 'HTTP/1.1',
      points: [{ timestampMs: 1_700_000_000_000, value: 310 }],
    },
  ],
  network: [
    {
      id: 'rx_mbps',
      label: 'recepción',
      points: [{ timestampMs: 1_700_000_000_000, value: 85 }],
    },
  ],
  linkUtilizationPct: 8.5,
  errorRate: [
    {
      id: 'error_rate_pct',
      label: 'tasa de errores',
      points: [{ timestampMs: 1_700_000_000_000, value: 0.2 }],
    },
  ],
  agentCpu: [
    {
      id: 'cpu_pct',
      label: 'CPU agente',
      points: [{ timestampMs: 1_700_000_000_000, value: 0.7 }],
    },
  ],
  agentRam: [
    {
      id: 'rss_mb',
      label: 'RAM agente',
      points: [{ timestampMs: 1_700_000_000_000, value: 18.4 }],
    },
  ],
  agentBandwidth: [
    {
      id: 'telemetry_kbps',
      label: 'Telemetría',
      points: [{ timestampMs: 1_700_000_000_000, value: 14.5 }],
    },
  ],
  nodeStatus: [{ timestampMs: 1_700_000_000_000, value: 1 }],
}

const SAMPLE_OVERHEAD: OverheadViewData = {
  summaries: [
    {
      nodeId: 'nodo-1',
      cpuMeanPct: 0.6,
      cpuP95Pct: 1.1,
      ramMeanMb: 18.0,
      ramP95Mb: 21.5,
      telemetryMeanKbps: 12.0,
      telemetryP95Kbps: 16.4,
      samples: 60,
    },
    {
      nodeId: 'nodo-2',
      cpuMeanPct: 1.9,
      cpuP95Pct: 2.4,
      ramMeanMb: 40.0,
      ramP95Mb: 46.0,
      telemetryMeanKbps: 14.0,
      telemetryP95Kbps: 18.0,
      samples: 60,
    },
  ],
  cpuByNode: [
    {
      id: 'nodo-1-cpu',
      label: 'nodo-1',
      points: [{ timestampMs: 1_700_000_000_000, value: 1.1 }],
    },
  ],
  ramByNode: [
    {
      id: 'nodo-1-ram',
      label: 'nodo-1',
      points: [{ timestampMs: 1_700_000_000_000, value: 21.5 }],
    },
  ],
  bandwidthByNode: [
    {
      id: 'nodo-1-bw',
      label: 'nodo-1',
      points: [{ timestampMs: 1_700_000_000_000, value: 16.4 }],
    },
  ],
}

function createMockClient(
  overrides: Partial<TelemetryClient> = {},
): TelemetryClient {
  return {
    fetchNodes: vi.fn(async () => SAMPLE_NODES),
    fetchSeries: vi.fn(async () => ({
      'nodo-1': [
        { timestampMs: 1_699_999_990_000, value: 20.0 },
        { timestampMs: 1_700_000_000_000, value: 24.5 },
      ],
    })),
    fetchNodeDetail: vi.fn(async () => SAMPLE_DETAIL),
    fetchOverhead: vi.fn(async () => SAMPLE_OVERHEAD),
    fetchStatusEvents: vi.fn(async () => [
      {
        id: 'nodo-2-inactive-1699999980000',
        timestampMs: 1_699_999_980_000,
        nodeId: 'nodo-2',
        status: 'inactive' as const,
        detail: 'Sin latidos (marcado inactivo)',
      },
      {
        id: 'nodo-1-active-1699999900000',
        timestampMs: 1_699_999_900_000,
        nodeId: 'nodo-1',
        status: 'active' as const,
        detail: 'Nodo activo (agente v0.1.0)',
      },
    ]),
    ...overrides,
  }
}

describe('Dashboard shell (#29) and overview (#30)', () => {
  test('renders top bar, navigation buttons, time window selector and neutral live indicator', async () => {
    const client = createMockClient()
    render(<App client={client} />)

    expect(screen.getByRole('heading', { level: 1 }).textContent).toBe(
      'Telemetría · Monitor de nodos',
    )
    const overviewBtn = screen.getByRole('button', { name: 'Vista general' })
    expect(overviewBtn.getAttribute('aria-current')).toBe('page')
    expect(screen.getByRole('button', { name: 'Detalle de nodo' })).toBeTruthy()
    expect(screen.getByRole('button', { name: 'Overhead del agente' })).toBeTruthy()
    expect(screen.getByRole('button', { name: '5 min' })).toBeTruthy()
    expect(screen.getByRole('button', { name: '1 h' })).toBeTruthy()
    expect(screen.getByRole('button', { name: '24 h' })).toBeTruthy()

    await waitFor(() => {
      expect(screen.getByTestId('load-phase').textContent).toContain('Series listas')
    })
    // Sin WebSocket activo (#29), no debe afirmar «En vivo».
    expect(screen.getByTestId('live-status').textContent).toBe('Solo consulta')
  })

  test('switches between the three dashboard views', async () => {
    const client = createMockClient()
    render(<App client={client} />)

    fireEvent.click(screen.getByRole('button', { name: 'Detalle de nodo' }))
    expect(screen.getByRole('button', { name: 'Detalle de nodo' }).getAttribute('aria-current')).toBe('page')
    expect(screen.getByRole('heading', { level: 2, name: 'Detalle de nodo' })).toBeTruthy()

    fireEvent.click(screen.getByRole('button', { name: 'Overhead del agente' }))
    expect(screen.getByRole('button', { name: 'Overhead del agente' }).getAttribute('aria-current')).toBe('page')
    expect(screen.getByText(/Consumo del agente frente a los criterios de la Tabla 4\.2/)).toBeTruthy()

    await waitFor(() => {
      expect(screen.getByTestId('load-phase').textContent).toContain('Series listas')
    })
  })

  test('changes time window preset while keeping overview sparklines fixed to 5m', async () => {
    const client = createMockClient()
    render(<App client={client} />)

    await waitFor(() => {
      expect(client.fetchSeries).toHaveBeenCalledWith(
        ['nodo-1', 'nodo-2'],
        { preset: '5m' },
        expect.any(AbortSignal),
      )
    })

    fireEvent.click(screen.getByRole('button', { name: '1 h' }))
    await waitFor(() => {
      expect(screen.getByTestId('load-phase').textContent).toContain('Ventana: 1 h')
    })

    fireEvent.click(screen.getByRole('button', { name: /Personalizado/ }))
    fireEvent.change(screen.getByLabelText('Desde'), {
      target: { value: '2026-12-01T10:00' },
    })
    fireEvent.change(screen.getByLabelText('Hasta'), {
      target: { value: '2026-12-01T11:00' },
    })
    fireEvent.click(screen.getByRole('button', { name: 'Aplicar' }))

    await waitFor(() => {
      expect(screen.getByTestId('load-phase').textContent).toContain(
        '2026-12-01T10:00 -> 2026-12-01T11:00',
      )
    })

    // Los mini-gráficos de la vista general siempre usan 5 min y no reconsultan /api/nodes.
    expect(client.fetchNodes).toHaveBeenCalledTimes(1)
    expect(client.fetchSeries).toHaveBeenCalledTimes(1)
  })

  test('fetchSeries preserves other nodes when one node fails (Promise.allSettled)', async () => {
    const fetchMock = vi.fn(async (url: string | URL) => {
      const target = String(url)
      if (target.includes('/nodes/nodo-2/')) {
        return new Response('server error', { status: 500 })
      }
      return new Response(JSON.stringify([{ timestampMs: 1_700_000_000_000, value: 42.5 }]), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      })
    })
    vi.stubGlobal('fetch', fetchMock)

    const httpClient = createHttpTelemetryClient('/api')
    const result = await httpClient.fetchSeries(['nodo-1', 'nodo-2'], { preset: '5m' })
    expect(result['nodo-1']).toEqual([{ timestampMs: 1_700_000_000_000, value: 42.5 }])
    expect(result['nodo-2']).toBeUndefined()
  })

  test('loads node status before historical series (critical rendering path)', async () => {
    let resolveSeries: ((data: Record<string, SeriesPoint[]>) => void) | undefined
    const client = createMockClient({
      fetchSeries: vi.fn(
        () =>
          new Promise<Record<string, SeriesPoint[]>>((resolve) => {
            resolveSeries = resolve
          }),
      ),
    })

    render(<App client={client} />)

    await waitFor(() => {
      expect(screen.getByText(/1 activos · 1 inactivos/)).toBeTruthy()
      expect(screen.getByTestId('load-phase').textContent).toContain('cargando series')
      // React pide las series después de pintar: sin esperar a la petición, no habría nada que resolver.
      expect(client.fetchSeries).toHaveBeenCalled()
    })

    resolveSeries?.({ 'nodo-1': [{ timestampMs: 1_700_000_000_000, value: 30 }] })
    await waitFor(() => {
      expect(screen.getByTestId('load-phase').textContent).toContain('Series listas (1 puntos)')
    })
  })

  test('renders node cards, system summary, status log and opens detail on card click (#30)', async () => {
    const client = createMockClient()
    render(<App client={client} />)

    await waitFor(() => {
      expect(screen.getByRole('button', { name: 'Abrir detalle de nodo-1' })).toBeTruthy()
      expect(screen.getByRole('button', { name: 'Abrir detalle de nodo-2' })).toBeTruthy()
    })

    // Resumen del sistema calculado sobre nodos activos.
    expect(screen.getByText('Latencia p95 máxima')).toBeTruthy()
    expect(screen.getByTestId('summary-throughput').textContent).toBe('310 req/s')
    expect(screen.getByTestId('summary-p95').textContent).toBe('12,4 ms')
    expect(screen.getByTestId('summary-errors').textContent).toBe('0,2 %')
    expect(screen.getByTestId('summary-bandwidth').textContent).toBe('14,5 kbps')

    // Sparkline SVG presente para nodo-1 y tabla de eventos reales cargada desde /api/events.
    await waitFor(() => {
      expect(screen.getByRole('img', { name: 'Serie de CPU de nodo-1' })).toBeTruthy()
      expect(screen.getByText('Sin latidos (marcado inactivo)')).toBeTruthy()
    })
    expect(client.fetchStatusEvents).toHaveBeenCalledTimes(1)
    expect(screen.getByText('Registro de eventos de estado')).toBeTruthy()

    // Clic en tarjeta abre la vista de detalle con el nodo seleccionado y sus 3 secciones (#31).
    fireEvent.click(screen.getByRole('button', { name: 'Abrir detalle de nodo-1' }))
    expect((screen.getByLabelText('Seleccionar nodo') as HTMLSelectElement).value).toBe('nodo-1')

    await waitFor(() => {
      expect(screen.getByText('Recursos de hardware (variables 1 a 5)')).toBeTruthy()
      expect(screen.getByText('Rendimiento de red (variables 6 a 10)')).toBeTruthy()
      expect(screen.getByText('Overhead del agente (variables 12 a 14) y estado (11)')).toBeTruthy()
      expect(screen.getByText('objetivo < 2 %')).toBeTruthy()
      expect(screen.getByText('objetivo < 50 MB')).toBeTruthy()
    })

    // Cambiar de nodo en el selector vuelve a solicitar el detalle para nodo-2.
    fireEvent.change(screen.getByLabelText('Seleccionar nodo'), { target: { value: 'nodo-2' } })
    await waitFor(() => {
      expect(client.fetchNodeDetail).toHaveBeenCalledWith(
        'nodo-2',
        { preset: '5m' },
        expect.any(AbortSignal),
      )
    })
  })

  test('renders agent overhead compliance table and threshold charts (#32)', async () => {
    const client = createMockClient()
    render(<App client={client} />)

    fireEvent.click(screen.getByRole('button', { name: 'Overhead del agente' }))

    await waitFor(() => {
      expect(screen.getByLabelText('CPU nodo-1: cumple')).toBeTruthy()
      expect(screen.getByLabelText('CPU nodo-2: excede el umbral')).toBeTruthy()
      expect(screen.getByLabelText('RAM nodo-1: cumple')).toBeTruthy()
      expect(screen.getByLabelText('Ancho de banda nodo-1: cumple')).toBeTruthy()
    })

    expect(screen.getByText('umbral 2 %')).toBeTruthy()
    expect(screen.getByText('umbral 50 MB')).toBeTruthy()
    expect(screen.getByText('umbral 1 % del enlace')).toBeTruthy()
  })

  test('applies live WebSocket metrics and status events in real time', async () => {
    let capturedHandlers: LiveSubscriptionHandlers | undefined
    const client = createMockClient({
      subscribeLive: vi.fn((handlers: LiveSubscriptionHandlers) => {
        capturedHandlers = handlers
        handlers.onStateChange('live')
        return () => {}
      }),
    })

    render(<App client={client} />)

    await waitFor(() => {
      expect(screen.getByText(/1 activos · 1 inactivos/)).toBeTruthy()
      expect(screen.getByTestId('live-status').textContent).toBe('En vivo')
    })

    // Llega evento de recuperación en vivo para nodo-2 y métrica actualizada para nodo-1.
    capturedHandlers?.onMessage({
      type: 'statusEvent',
      nodeId: 'nodo-2',
      timestampMs: 1_700_000_030_000,
      status: 'active',
      lastHeartbeatMs: 1_700_000_030_000,
      agentVersion: '0.1.0',
    })
    capturedHandlers?.onMessage({
      type: 'metrics',
      nodeId: 'nodo-1',
      timestampMs: 1_700_000_031_000,
      metrics: {
        cpu: { totalPct: 77.5, perCorePct: [77.5] },
      },
    })

    await waitFor(() => {
      expect(screen.getByText(/2 activos · 0 inactivos/)).toBeTruthy()
      expect(screen.getByText('77,5 %')).toBeTruthy()
      expect(screen.getByText('Latido recibido (en vivo)')).toBeTruthy()
    })

    // Muestra atrasada (búfer reenviado) con timestamp anterior debe ignorarse (#72).
    capturedHandlers?.onMessage({
      type: 'metrics',
      nodeId: 'nodo-1',
      timestampMs: 1_700_000_010_000,
      metrics: {
        cpu: { totalPct: 11.1, perCorePct: [11.1] },
      },
    })

    await waitFor(() => {
      expect(screen.getByText('77,5 %')).toBeTruthy()
      expect(screen.queryByText('11,1 %')).toBeNull()
    })
  })

  test('overhead view does not refetch on live metrics and WS reconnect reloads /api/nodes (#72)', async () => {
    let capturedHandlers: LiveSubscriptionHandlers | undefined
    const client = createMockClient({
      subscribeLive: vi.fn((handlers: LiveSubscriptionHandlers) => {
        capturedHandlers = handlers
        handlers.onStateChange('live')
        return () => {}
      }),
    })

    render(<App client={client} />)

    await waitFor(() => {
      expect(client.fetchNodes).toHaveBeenCalledTimes(1)
    })

    // Abrir vista de overhead y enviar varias métricas en vivo: fetchOverhead solo se ejecuta una vez.
    fireEvent.click(screen.getByRole('button', { name: 'Overhead del agente' }))
    await waitFor(() => {
      expect(client.fetchOverhead).toHaveBeenCalledTimes(1)
    })

    capturedHandlers?.onMessage({
      type: 'metrics',
      nodeId: 'nodo-1',
      timestampMs: 1_700_000_040_000,
      metrics: { cpu: { totalPct: 50, perCorePct: [50] } },
    })
    capturedHandlers?.onMessage({
      type: 'metrics',
      nodeId: 'nodo-1',
      timestampMs: 1_700_000_041_000,
      metrics: { cpu: { totalPct: 55, perCorePct: [55] } },
    })

    expect(client.fetchOverhead).toHaveBeenCalledTimes(1)

    // Simular desconexión y reconexión del WebSocket: debe recargar /api/nodes y /api/events.
    capturedHandlers?.onStateChange('reconnecting')
    capturedHandlers?.onStateChange('live')

    await waitFor(() => {
      expect(client.fetchNodes).toHaveBeenCalledTimes(2)
      expect(client.fetchStatusEvents).toHaveBeenCalledTimes(2)
    })
  })

  test('fetchNodeDetail separates protocols, interfaces and Table 4.9 tags (#69)', async () => {
    const fetchMock = vi.fn(async (url: string | URL) => {
      const target = String(url)
      if (target.includes('var=cpu')) {
        return new Response(
          JSON.stringify([
            { time: '2026-12-01T10:00:00Z', field: 'usage_pct', value: 40, tags: { core: 'total' } },
            { time: '2026-12-01T10:00:00Z', field: 'usage_pct', value: 60, tags: { core: '0' } },
          ]),
          { status: 200 },
        )
      }
      if (target.includes('var=disk')) {
        return new Response(
          JSON.stringify([
            { time: '2026-12-01T10:00:00Z', field: 'used_gb', value: 12.5, tags: { mount: '/data' } },
            { time: '2026-12-01T10:00:00Z', field: 'used_pct', value: 25.0, tags: { mount: '/data' } },
          ]),
          { status: 200 },
        )
      }
      if (target.includes('var=requests')) {
        return new Response(
          JSON.stringify([
            { time: '2026-12-01T10:00:00Z', field: 'p95_ms', value: 200, tags: { protocol: 'http1' } },
            { time: '2026-12-01T10:00:00Z', field: 'p95_ms', value: 5, tags: { protocol: 'grpc' } },
            { time: '2026-12-01T10:00:00Z', field: 'error_rate_pct', value: 1.5, tags: { protocol: 'http1' } },
            { time: '2026-12-01T10:00:00Z', field: 'error_rate_pct', value: 0.1, tags: { protocol: 'grpc' } },
          ]),
          { status: 200 },
        )
      }
      if (target.includes('var=net')) {
        return new Response(
          JSON.stringify([
            { time: '2026-12-01T10:00:00Z', field: 'rx_mbps', value: 50, tags: { iface: 'eth0' } },
            { time: '2026-12-01T10:00:00Z', field: 'rx_mbps', value: 12, tags: { iface: 'eth1' } },
            { time: '2026-12-01T10:00:00Z', field: 'utilization_pct', value: 5.0, tags: { iface: 'eth0' } },
          ]),
          { status: 200 },
        )
      }
      return new Response(JSON.stringify([]), { status: 200 })
    })
    vi.stubGlobal('fetch', fetchMock)

    const httpClient = createHttpTelemetryClient('/api')
    const detail = await httpClient.fetchNodeDetail!('nodo-1', { preset: '1h' })

    expect(detail.cpu.map((s) => s.label)).toEqual(['total', 'núcleo 0'])
    expect(detail.disks).toEqual([{ mountPoint: '/data', usedGb: 12.5, usedPct: 25 }])
    expect(detail.latency.map((s) => s.label)).toEqual(['gRPC p95', 'HTTP/1.1 p95'])
    expect(detail.errorRate.map((s) => s.label)).toEqual(['gRPC errores', 'HTTP/1.1 errores'])
    expect(detail.network.map((s) => s.label)).toEqual(['recepción (eth0)', 'recepción (eth1)'])
  })

  test('MultiSeriesChart handles very large series without stack overflow and renders time ticks (#69)', () => {
    const base = 1_700_000_000_000
    const largePoints: SeriesPoint[] = []
    for (let i = 0; i < 150_000; i += 1) {
      largePoints.push({ timestampMs: base + i * 1000, value: (i % 100) + 0.5 })
    }

    render(
      <MultiSeriesChart
        title="Serie grande 24 h"
        unit="%"
        series={[{ id: 'cpu', label: 'total', points: largePoints }]}
      />,
    )

    const svg = screen.getByRole('img', { name: 'Serie grande 24 h' })
    expect(svg).toBeTruthy()
    // 3 marcas de eje Y + 3 marcas de hora en eje X.
    expect(svg.querySelectorAll('text.chart-svg__axis').length).toBe(6)
  })
})
