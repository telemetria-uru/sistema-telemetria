// Mapa isométrico en vivo del sistema. Cada punto que viaja es un lote que el servidor acaba de recibir.

import { useState, useSyncExternalStore } from 'react'
import type { CSSProperties } from 'react'
import { nodeLineColor } from '../nodeColors'
import { HelpTip } from './HelpTip'
import type { LiveConnectionState, NodeSummary } from '../types/telemetry'

interface SystemTopologyMapProps {
  nodes: NodeSummary[]
  liveState: LiveConnectionState
  onSelectNode: (nodeId: string) => void
}

// Punto del suelo, en casillas. `x` avanza hacia abajo a la derecha e `y` hacia abajo a la izquierda.
type Floor = readonly [x: number, y: number]

interface Layout {
  width: number
  height: number
  origin: readonly [number, number]
  /** Píxeles que avanza en horizontal una casilla; en vertical avanza la mitad. */
  unit: number
  nodeStep: number
  nodeHalf: number
  nodesMiddle: number
  bendX: number
  server: Floor
  serverHalf: number
  influx: Floor
  api: Floor
  panel: Floor
  /** Placa que agrupa lo que se ejecuta en el servidor central. */
  plate: readonly [x0: number, y0: number, x1: number, y1: number]
  compact: boolean
}

const WIDE: Layout = {
  width: 1180,
  height: 486,
  origin: [460, 92],
  unit: 43,
  nodeStep: 2.1,
  nodeHalf: 0.62,
  nodesMiddle: 4,
  bendX: 1.9,
  server: [7.4, 3],
  serverHalf: 1,
  influx: [11.3, 3],
  api: [11.3, -0.6],
  panel: [11.3, -3.5],
  plate: [5.9, -2, 12.6, 5.1],
  compact: false,
}

const NARROW: Layout = {
  width: 360,
  height: 276,
  origin: [184, 50],
  unit: 20.8,
  nodeStep: 1.6,
  nodeHalf: 0.5,
  nodesMiddle: 3.2,
  bendX: 1.1,
  server: [5.2, 3],
  serverHalf: 0.8,
  influx: [8.8, 3],
  api: [5.2, 7.6],
  panel: [5.2, 11],
  plate: [4, 1.8, 10, 8.8],
  compact: true,
}

const NARROW_QUERY = '(max-width: 760px)'

function subscribeNarrow(onChange: () => void): () => void {
  if (typeof window.matchMedia !== 'function') {
    return () => undefined
  }
  const query = window.matchMedia(NARROW_QUERY)
  query.addEventListener('change', onChange)
  return () => query.removeEventListener('change', onChange)
}

function isNarrow(): boolean {
  return typeof window.matchMedia === 'function' && window.matchMedia(NARROW_QUERY).matches
}

// Proyección isométrica 2:1; `z` es la altura en píxeles.
function project(layout: Layout, [x, y]: Floor, z = 0): [number, number] {
  return [
    layout.origin[0] + (x - y) * layout.unit,
    layout.origin[1] + ((x + y) * layout.unit) / 2 - z,
  ]
}

function pointList(points: ReadonlyArray<readonly [number, number]>): string {
  return points.map(([x, y]) => `${x.toFixed(1)},${y.toFixed(1)}`).join(' ')
}

function floorPath(layout: Layout, points: readonly Floor[]): string {
  return points
    .map((point, i) => {
      const [x, y] = project(layout, point)
      return `${i === 0 ? 'M' : 'L'}${x.toFixed(1)} ${y.toFixed(1)}`
    })
    .join('')
}

interface BoxProps {
  layout: Layout
  at: Floor
  half: number
  height: number
  base?: number
  color?: string
}

// Caja apoyada en el suelo. Con `color`, las caras son tonos de ese color.
function Box({ layout, at: [x, y], half, height, base = 0, color }: BoxProps) {
  const top = base + height
  const corner = (dx: number, dy: number, z: number) =>
    project(layout, [x + dx * half, y + dy * half], z)
  return (
    <g
      className={color ? 'iso-box iso-box--color' : 'iso-box'}
      style={color ? ({ '--box': color } as CSSProperties) : undefined}
    >
      <polygon
        className="iso-box__left"
        points={pointList([corner(-1, 1, top), corner(1, 1, top), corner(1, 1, base), corner(-1, 1, base)])}
      />
      <polygon
        className="iso-box__right"
        points={pointList([corner(1, 1, top), corner(1, -1, top), corner(1, -1, base), corner(1, 1, base)])}
      />
      <polygon
        className="iso-box__top"
        points={pointList([corner(-1, -1, top), corner(1, -1, top), corner(1, 1, top), corner(-1, 1, top)])}
      />
    </g>
  )
}

function Slab({ layout, area: [x0, y0, x1, y1] }: { layout: Layout; area: Layout['plate'] }) {
  const thickness = layout.compact ? 4 : 7
  const at = (x: number, y: number, z = 0) => project(layout, [x, y], z)
  return (
    <g className="iso-slab">
      <polygon
        className="iso-slab__edge"
        points={pointList([at(x0, y1), at(x1, y1), at(x1, y0), at(x1, y0, -thickness), at(x1, y1, -thickness), at(x0, y1, -thickness)])}
      />
      <polygon
        className="iso-slab__top"
        points={pointList([at(x0, y0), at(x1, y0), at(x1, y1), at(x0, y1)])}
      />
    </g>
  )
}

// Texto tumbado sobre el suelo, a lo largo del eje `x`.
function FloorText({ layout, at, children }: { layout: Layout; at: Floor; children: string }) {
  const [x, y] = project(layout, at)
  return (
    <text className="iso-floor-text" transform={`matrix(0.894 0.447 -0.894 0.447 ${x.toFixed(1)} ${y.toFixed(1)})`}>
      {children}
    </text>
  )
}

interface LabelProps {
  layout: Layout
  at: Floor
  z: number
  title: string
  meta?: string
  anchor?: 'start' | 'middle'
}

function Label({ layout, at, z, title, meta, anchor = 'middle' }: LabelProps) {
  const [x, y] = project(layout, at, z)
  return (
    <text className="iso-label" x={x} y={meta ? y - 15 : y} textAnchor={anchor}>
      {title}
      {meta && (
        <tspan className="iso-label__meta" x={x} dy="15">
          {meta}
        </tspan>
      )}
    </text>
  )
}

function Database({ layout, at, height }: { layout: Layout; at: Floor; height: number }) {
  const [x, floor] = project(layout, at)
  const rx = layout.unit * 0.86
  const ry = rx / 2
  const arc = (y: number) => `M${x - rx} ${y}A${rx} ${ry} 0 0 0 ${x + rx} ${y}`
  return (
    <g className="iso-db">
      <path className="iso-db__side" d={`${arc(floor)}V${floor - height}H${x - rx}Z`} />
      <path className="iso-db__seam" d={arc(floor - height / 3) + arc(floor - (height * 2) / 3)} />
      <ellipse className="iso-db__top" cx={x} cy={floor - height} rx={rx} ry={ry} />
    </g>
  )
}

// Pantalla del panel: una barra por nodo con su uso de CPU.
function Screen({ layout, at: [x, y], nodes }: { layout: Layout; at: Floor; nodes: NodeSummary[] }) {
  const height = layout.compact ? 40 : 70
  const foot = layout.compact ? 5 : 9
  const half = layout.compact ? 1.15 : 1.25
  const depth = 0.16
  const front = (u: number, v: number) =>
    project(layout, [x - half + u * half * 2, y + depth], foot + v * height)
  const slot = 0.84 / Math.max(1, nodes.length)
  return (
    <g>
      <Box layout={layout} at={[x, y]} half={0.5} height={foot} />
      <polygon
        className="iso-screen__side"
        points={pointList([
          front(1, 0),
          front(1, 1),
          project(layout, [x + half, y - depth], foot + height),
          project(layout, [x + half, y - depth], foot),
        ])}
      />
      <polygon
        className="iso-screen__side"
        points={pointList([
          front(0, 1),
          front(1, 1),
          project(layout, [x + half, y - depth], foot + height),
          project(layout, [x - half, y - depth], foot + height),
        ])}
      />
      <polygon className="iso-screen" points={pointList([front(0, 0), front(1, 0), front(1, 1), front(0, 1)])} />
      {nodes.map((node, i) => {
        const u0 = 0.08 + i * slot + slot * 0.15
        const u1 = u0 + slot * 0.7
        const v = 0.12 + (node.status === 'active' ? Math.min(100, Math.max(6, node.cpuPct)) / 100 : 0.02) * 0.76
        return (
          <polygon
            key={node.nodeId}
            fill={node.status === 'active' ? nodeLineColor(i) : 'var(--mute)'}
            points={pointList([front(u0, 0.12), front(u1, 0.12), front(u1, v), front(u0, v)])}
          />
        )
      })}
    </g>
  )
}

export function SystemTopologyMap({ nodes, liveState, onSelectNode }: SystemTopologyMapProps) {
  const narrow = useSyncExternalStore(subscribeNarrow, isNarrow, () => false)
  const [paused, setPaused] = useState(false)

  if (nodes.length === 0) {
    return null
  }

  const layout = narrow ? NARROW : WIDE
  const isLive = liveState === 'live'
  const { server, influx, api, panel } = layout
  const middle = (nodes.length - 1) / 2
  // Con muchos nodos se juntan para ocupar el mismo espacio que cinco.
  const step = Math.min(layout.nodeStep, (layout.nodeStep * 4) / Math.max(1, nodes.length - 1))
  const half = Math.min(layout.nodeHalf, step * 0.4)
  const lane = Math.min(0.3, 1.2 / nodes.length)
  const bodyHeight = layout.compact ? 9 : 16
  const maxCpuHeight = layout.compact ? 26 : 46
  const towerHeight = layout.compact ? 44 : 84

  const toApi: Floor[] = [server, [server[0], api[1]], api]
  const toPanel: Floor[] = [api, [api[0], panel[1]], panel]
  const storePath = floorPath(layout, [server, influx])
  const livePath = floorPath(layout, toApi)
  const panelPath = floorPath(layout, toPanel)
  const historyPath = floorPath(layout, [influx, [influx[0], api[1]], api])

  const routes = nodes.map((node, i) => {
    const offset = i - middle
    const at: Floor = [0, layout.nodesMiddle + offset * step]
    const arrival = server[1] + offset * lane
    // Las líneas exteriores giran más lejos: así ninguna cruza a otra.
    const bend = layout.bendX + Math.abs(offset) * lane * 1.6
    const route: Floor[] = [at, [bend, at[1]], [bend, arrival], [server[0], arrival]]
    return {
      node,
      at,
      color: nodeLineColor(i),
      active: node.status === 'active',
      path: floorPath(layout, route),
      fullPath: floorPath(layout, [...route, ...toApi, ...toPanel.slice(1)]),
    }
  })
  const firstY = routes[0]?.at[1] ?? 0
  const lastY = routes[routes.length - 1]?.at[1] ?? 0

  return (
    <section className="topology" aria-label="Recorrido de las métricas en vivo">
      <div className="topology__head">
        <div>
          <div className="topology__title">
            <h2 className="section-heading">Recorrido en vivo</h2>
            <HelpTip label="Cómo leer el mapa">
              Cada punto es un lote que el servidor acaba de recibir. La altura de cada columna es el uso de CPU.
            </HelpTip>
          </div>
          {!isLive && (
            <p className="topology__subtitle">
              Sin conexión en vivo: el mapa muestra el último estado conocido.
            </p>
          )}
        </div>
        {isLive && (
          <button type="button" className="topology__pause" onClick={() => setPaused((value) => !value)}>
            <svg viewBox="0 0 16 16" aria-hidden="true">
              <path d={paused ? 'M5 3.2v9.6L12.6 8Z' : 'M4 3h3v10H4zM9 3h3v10H9z'} />
            </svg>
            {paused ? 'Reanudar animación' : 'Pausar animación'}
          </button>
        )}
      </div>

      <svg
        className={`topology__svg ${layout.compact ? 'topology__svg--compact' : ''}`}
        viewBox={`0 0 ${layout.width} ${layout.height}`}
        role="group"
        aria-label="Los nodos envían sus lotes a ingesta-grpc, que los guarda en InfluxDB y los pasa en vivo a la API y al panel web"
      >
        <Slab layout={layout} area={[-1.1, firstY - 1.1, 1.1, lastY + 1.1]} />
        <Slab layout={layout} area={layout.plate} />
        {!layout.compact && (
          <FloorText layout={layout} at={[layout.plate[0] + 0.5, layout.plate[3] - 0.25]}>
            Servidor central
          </FloorText>
        )}

        <path className="iso-track iso-track--history" d={historyPath} />
        <path className="iso-track iso-track--main" d={storePath} />
        <path className={`iso-track iso-track--main ${isLive ? '' : 'iso-track--off'}`} d={livePath} />
        <path className={`iso-track iso-track--main ${isLive ? '' : 'iso-track--off'}`} d={panelPath} />
        {routes.map(({ node, path, color, active }) => (
          <path
            key={node.nodeId}
            className={`iso-track ${active ? '' : 'iso-track--off'}`}
            style={active ? { stroke: color } : undefined}
            d={path}
          />
        ))}

        {/* La clave cambia con cada lote: React vuelve a crear los puntos y su animación empieza de nuevo. */}
        {isLive &&
          !paused &&
          routes.map(({ node, fullPath, color, active }) =>
            active ? (
              <g key={`${node.nodeId}-${node.lastHeartbeatMs}`} style={{ '--packet': color } as CSSProperties}>
                <circle className="iso-packet" r={layout.compact ? 4 : 6.5} style={{ offsetPath: `path("${fullPath}")` }} />
                <circle
                  className="iso-packet iso-packet--store"
                  r={layout.compact ? 3.2 : 5}
                  style={{ offsetPath: `path("${storePath}")` }}
                />
              </g>
            ) : null,
          )}

        {/* De atrás hacia delante, para que las piezas cercanas tapen a las lejanas. */}
        {routes.map(({ node, at, color, active }) => {
          const cpu = Math.min(100, Math.max(0, node.cpuPct))
          const cpuHeight = active ? 3 + (cpu / 100) * maxCpuHeight : 0
          return (
            <g
              key={node.nodeId}
              className={`iso-node ${active ? '' : 'iso-node--inactive'}`}
              role="button"
              tabIndex={0}
              aria-label={`Inspeccionar ${node.nodeId} en el mapa`}
              onClick={() => onSelectNode(node.nodeId)}
              onKeyDown={(event) => {
                if (event.key === 'Enter' || event.key === ' ') {
                  event.preventDefault()
                  onSelectNode(node.nodeId)
                }
              }}
            >
              <Box layout={layout} at={at} half={half} height={bodyHeight} />
              {active && (
                <Box layout={layout} at={at} half={half * 0.58} height={cpuHeight} base={bodyHeight} color={color} />
              )}
              <Label
                layout={layout}
                at={at}
                z={bodyHeight + cpuHeight + half * layout.unit * 0.58 + (layout.compact ? 5 : 10)}
                title={layout.compact ? node.nodeId.replace(/^nodo-/, '') : node.nodeId}
                meta={layout.compact ? undefined : active ? `${node.cpuPct.toFixed(1).replace('.', ',')} % CPU` : 'inactivo'}
              />
            </g>
          )
        })}

        <Screen layout={layout} at={panel} nodes={nodes} />
        <Box layout={layout} at={api} half={0.8} height={layout.compact ? 14 : 26} />
        <g>
          {[0, 1, 2].map((level) => (
            <Box
              key={level}
              layout={layout}
              at={server}
              half={layout.serverHalf}
              height={towerHeight / 3 - 4}
              base={(level * towerHeight) / 3}
            />
          ))}
        </g>
        <Database layout={layout} at={influx} height={layout.compact ? 30 : 54} />

        <Label layout={layout} at={panel} z={layout.compact ? 66 : 112} title="Panel web" />
        <Label layout={layout} at={api} z={layout.compact ? 37 : 70} title="API" />
        {/* A la derecha de la torre: por la izquierda llegan las líneas de los nodos. */}
        <Label
          layout={layout}
          at={[server[0] + layout.serverHalf * 0.75, server[1] - layout.serverHalf * 0.75]}
          z={towerHeight + (layout.compact ? 10 : 22)}
          title={layout.compact ? 'Servidor' : 'ingesta-grpc'}
          anchor="start"
        />
        <Label layout={layout} at={influx} z={layout.compact ? 46 : 82} title="InfluxDB" />
      </svg>
    </section>
  )
}
