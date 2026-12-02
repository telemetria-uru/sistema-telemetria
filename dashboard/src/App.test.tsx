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
    ...overrides,
  }
}

describe('Dashboard shell (#29) and overview (#30)', () => {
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
    fireEvent.change(screen.getByLabelText('Desde'), {
      target: { value: '2026-12-01T10:00' },
    })
    fireEvent.change(screen.getByLabelText('Hasta'), {
      target: { value: '2026-12-01T11:00' },
    })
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
    expect(screen.getByTestId('summary-throughput').textContent).toBe('310 req/s')
    expect(screen.getByTestId('summary-p95').textContent).toBe('12,4 ms')
    expect(screen.getByTestId('summary-errors').textContent).toBe('0,2 %')
    expect(screen.getByTestId('summary-bandwidth').textContent).toBe('14,5 kbps')

    // Sparkline SVG presente para nodo-1 y tabla de eventos renderizada.
    await waitFor(() => {
      expect(screen.getByRole('img', { name: 'Serie de CPU de nodo-1' })).toBeTruthy()
    })
    expect(screen.getByText('Registro de eventos de estado')).toBeTruthy()
    expect(screen.getByText('Sin latidos durante 15 s (3 latidos perdidos)')).toBeTruthy()

    // Clic en tarjeta abre la vista de detalle con el nodo seleccionado.
    fireEvent.click(screen.getByRole('button', { name: 'Abrir detalle de nodo-1' }))
    expect(screen.getByRole('tabpanel', { name: 'Detalle de nodo' })).toBeTruthy()
    expect(screen.getByText('Detalle de nodo · nodo-1')).toBeTruthy()
  })
})
