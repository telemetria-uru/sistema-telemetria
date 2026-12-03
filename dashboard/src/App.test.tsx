import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { createHttpTelemetryClient } from './api/telemetryClient'
import { App } from './App'
import type { NodeSummary, SeriesPoint, TelemetryClient } from './types/telemetry'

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
    expect(screen.getByRole('heading', { level: 2, name: 'Overhead del agente' })).toBeTruthy()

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

    // Clic en tarjeta abre la vista de detalle con el nodo seleccionado.
    fireEvent.click(screen.getByRole('button', { name: 'Abrir detalle de nodo-1' }))
    expect(screen.getByText('Detalle de nodo · nodo-1')).toBeTruthy()
  })
})
