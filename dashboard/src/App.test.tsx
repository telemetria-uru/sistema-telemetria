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
    errorRatePct: 0.1,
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
  },
]

function createMockClient(
  overrides: Partial<TelemetryClient> = {},
): TelemetryClient {
  return {
    fetchNodes: vi.fn(async () => SAMPLE_NODES),
    fetchSeries: vi.fn(async () => ({
      'nodo-1': [{ timestampMs: 1_700_000_000_000, value: 24.5 }],
    })),
    ...overrides,
  }
}

describe('Dashboard shell (#29)', () => {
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

  test('changes time window preset without refetching nodes and supports custom range', async () => {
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
      expect(client.fetchSeries).toHaveBeenCalledWith(
        ['nodo-1', 'nodo-2'],
        { preset: '1h' },
        expect.any(AbortSignal),
      )
    })

    fireEvent.click(screen.getByRole('button', { name: /Personalizado/ }))
    const fromInput = screen.getByLabelText('Desde')
    const toInput = screen.getByLabelText('Hasta')
    fireEvent.change(fromInput, { target: { value: '2026-12-01T10:00' } })
    fireEvent.change(toInput, { target: { value: '2026-12-01T11:00' } })
    fireEvent.click(screen.getByRole('button', { name: 'Aplicar' }))

    await waitFor(() => {
      expect(client.fetchSeries).toHaveBeenCalledWith(
        ['nodo-1', 'nodo-2'],
        { preset: 'custom', from: '2026-12-01T10:00', to: '2026-12-01T11:00' },
        expect.any(AbortSignal),
      )
    })

    // Cambiar de ventana no debe volver a consultar /api/nodes.
    expect(client.fetchNodes).toHaveBeenCalledTimes(1)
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

    // Fase 1 resuelta antes de que terminen las series.
    await waitFor(() => {
      expect(screen.getByText(/1 activos · 1 inactivos/)).toBeTruthy()
      expect(screen.getByTestId('load-phase').textContent).toContain('cargando series')
    })

    // Fase 2 completa después.
    resolveSeries?.({ 'nodo-1': [{ timestampMs: 1_700_000_000_000, value: 30 }] })
    await waitFor(() => {
      expect(screen.getByTestId('load-phase').textContent).toContain('Series listas (1 puntos)')
    })
  })
})
