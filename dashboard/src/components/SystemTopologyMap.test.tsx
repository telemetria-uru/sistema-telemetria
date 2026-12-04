// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { NodeSummary } from '../types/telemetry'
import { SystemTopologyMap } from './SystemTopologyMap'

function node(nodeId: string, status: NodeSummary['status']): NodeSummary {
  return { nodeId, status, cpuPct: 40, lastHeartbeatMs: 1_000 } as NodeSummary
}

const NODES = [node('nodo-1', 'active'), node('nodo-2', 'inactive')]

afterEach(cleanup)

describe('SystemTopologyMap', () => {
  it('solo anima los lotes de los nodos activos y permite pausarlos', () => {
    const { container } = render(
      <SystemTopologyMap nodes={NODES} liveState="live" onSelectNode={vi.fn()} />,
    )
    // Un punto hacia el panel y otro hacia InfluxDB, solo de nodo-1.
    expect(container.querySelectorAll('.iso-packet')).toHaveLength(2)

    fireEvent.click(screen.getByRole('button', { name: 'Pausar animación' }))
    expect(container.querySelectorAll('.iso-packet')).toHaveLength(0)
    expect(screen.getByRole('button', { name: 'Reanudar animación' })).toBeTruthy()
  })

  it('no simula tráfico cuando no hay conexión en vivo', () => {
    const { container } = render(
      <SystemTopologyMap nodes={NODES} liveState="disconnected" onSelectNode={vi.fn()} />,
    )
    expect(container.querySelectorAll('.iso-packet')).toHaveLength(0)
    expect(screen.getByText(/Sin conexión en vivo/)).toBeTruthy()
  })

  it('abre el detalle del nodo también con el teclado', () => {
    const onSelectNode = vi.fn()
    render(<SystemTopologyMap nodes={NODES} liveState="live" onSelectNode={onSelectNode} />)
    fireEvent.keyDown(screen.getByRole('button', { name: 'Inspeccionar nodo-2 en el mapa' }), {
      key: 'Enter',
    })
    expect(onSelectNode).toHaveBeenCalledWith('nodo-2')
  })
})
