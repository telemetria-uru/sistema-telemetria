import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { App } from './App'
import type { NodeSummary, SeriesPoint, TelemetryClient } from './types/telemetry'

afterEach(() => {
  cleanup()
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
  test('renders top bar, tabs, time window selector and live indicator', async () => {
    const client = createMockClient()
    render(<App client={client} />)

    expect(screen.getByRole('heading', { level: 1 }).textContent).toBe(
      'Telemetría · Monitor de nodos',
    )
    expect(screen.getByRole('tab', { name: 'Vista general' })).toBeTruthy()
    expect(screen.getByRole('tab', { name: 'Detalle de nodo' })).toBeTruthy()
    expect(screen.getByRole('tab', { name: 'Overhead del agente' })).toBeTruthy()
    expect(screen.getByRole('button', { name: '5 min' })).toBeTruthy()
    expect(screen.getByRole('button', { name: '1 h' })).toBeTruthy()
    expect(screen.getByRole('button', { name: '24 h' })).toBeTruthy()

    await waitFor(() => {
      expect(screen.getByTestId('live-status').textContent).toBe('En vivo')
    })
  })

  test('switches between the three dashboard views', async () => {
    const client = createMockClient()
    render(<App client={client} />)

    fireEvent.click(screen.getByRole('tab', { name: 'Detalle de nodo' }))
    expect(screen.getByRole('tabpanel', { name: 'Detalle de nodo' })).toBeTruthy()

    fireEvent.click(screen.getByRole('tab', { name: 'Overhead del agente' }))
    expect(screen.getByRole('tabpanel', { name: 'Overhead del agente' })).toBeTruthy()

    await waitFor(() => {
      expect(screen.getByTestId('load-phase').textContent).toContain('Series listas')
    })
  })

  test('changes time window preset and supports custom range', async () => {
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
