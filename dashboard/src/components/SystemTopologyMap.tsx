// Mapa topológico isométrico 3D en vivo: nodos, servidor central, InfluxDB, API y panel web.

import type { CSSProperties } from 'react'
import type { LiveConnectionState, NodeSummary } from '../types/telemetry'

interface SystemTopologyMapProps {
  nodes: NodeSummary[]
  liveState: LiveConnectionState
  onSelectNode: (nodeId: string) => void
}

const LINE_CLASSES = ['a', 'b', 'c', 'd', 'e'] as const

function formatCpu(value: number): string {
  return `${value.toFixed(1).replace('.', ',')} %`
}

// Dibuja un prisma isométrico 3D centrado en (cx, cy) con semiancho rx, semialto ry y altura h.
function IsoPrism({
  cx,
  cy,
  rx,
  ry,
  h,
  topClass,
  leftClass,
  rightClass,
}: {
  cx: number
  cy: number
  rx: number
  ry: number
  h: number
  topClass: string
  leftClass: string
  rightClass: string
}) {
  const topY = cy - h
  const topPoints = `${cx},${topY - ry} ${cx + rx},${topY} ${cx},${topY + ry} ${cx - rx},${topY}`
  const leftPoints = `${cx - rx},${topY} ${cx},${topY + ry} ${cx},${cy + ry} ${cx - rx},${cy}`
  const rightPoints = `${cx + rx},${topY} ${cx},${topY + ry} ${cx},${cy + ry} ${cx + rx},${cy}`

  return (
    <g>
      <polygon className={leftClass} points={leftPoints} />
      <polygon className={rightClass} points={rightPoints} />
      <polygon className={topClass} points={topPoints} />
    </g>
  )
}

// Dibuja un cilindro isométrico (pila de discos para InfluxDB).
function IsoCylinder({
  cx,
  cy,
  rx,
  ry,
  h,
}: {
  cx: number
  cy: number
  rx: number
  ry: number
  h: number
}) {
  const topY = cy - h
  return (
    <g>
      <path
        className="iso-face-side"
        d={`M${cx - rx},${topY} L${cx - rx},${cy} A${rx},${ry} 0 0,0 ${cx + rx},${cy} L${cx + rx},${topY} Z`}
      />
      <ellipse className="iso-face-top" cx={cx} cy={topY} rx={rx} ry={ry} />
      {/* Bandas internas de almacenamiento de series temporales */}
      <path
        className="iso-ring-seam"
        d={`M${cx - rx},${topY + h * 0.34} A${rx},${ry} 0 0,0 ${cx + rx},${topY + h * 0.34}`}
      />
      <path
        className="iso-ring-seam"
        d={`M${cx - rx},${topY + h * 0.68} A${rx},${ry} 0 0,0 ${cx + rx},${topY + h * 0.68}`}
      />
    </g>
  )
}

export function SystemTopologyMap({
  nodes,
  liveState,
  onSelectNode,
}: SystemTopologyMapProps) {
  if (nodes.length === 0) {
    return null
  }

  const count = nodes.length
  const isLive = liveState === 'live'
  const activeCount = nodes.filter((n) => n.status === 'active').length
  const hasActiveNodes = activeCount > 0

  // Coordenadas maestras del escenario isométrico (1140 x 370).
  const server = { x: 528, y: 196 }
  const influx = { x: 748, y: 118 }
  const api = { x: 836, y: 248 }
  const panel = { x: 1028, y: 184 }

  // Distribución isométrica escalonada de los nodos en el flanco izquierdo.
  const routes = nodes.map((node, i) => {
    const t = count === 1 ? 0.5 : i / (count - 1)
    const y = Math.round(count <= 2 ? 118 + t * 144 : 74 + t * 212)
    const x = Math.round(196 + i * (count <= 2 ? 36 : 18))
    const arrivalOffset = (i - (count - 1) / 2) * 11
    const targetY = Math.round(server.y - 4 + arrivalOffset)
    const startX = x + 36
    const startY = y + 4
    const bendX = Math.max(startX + 42, Math.round(456 - Math.abs(targetY - startY) * 0.85))
    const path = `M${startX} ${startY} L${bendX} ${startY} L468 ${targetY} L${server.x - 42} ${targetY}`
    const lineClass = LINE_CLASSES[i % LINE_CLASSES.length] ?? 'b'
    return { node, x, y, path, lineClass, delaySec: -(i * 0.9) }
  })

  // Rutas isométricas del núcleo hacia persistencia, API y panel.
  const serverToInflux = `M${server.x + 40} ${server.y - 16} L638 ${server.y - 16} L682 ${influx.y + 4} L${influx.x - 32} ${influx.y + 4}`
  const influxToApi = `M${influx.x + 28} ${influx.y + 12} L796 ${influx.y + 12} L816 ${api.y - 26}`
  const serverToApiLive = `M${server.x + 40} ${server.y + 14} L650 ${server.y + 14} L702 ${api.y + 4} L${api.x - 38} ${api.y + 4}`
  const apiToPanel = `M${api.x + 36} ${api.y - 4} L926 ${api.y - 4} L962 ${panel.y + 8} L${panel.x - 36} ${panel.y + 8}`

  return (
    <section className="topology" aria-label="Flujo de telemetría en vivo">
      <div className="topology__head">
        <div>
          <h2 className="section-heading">Topología en vivo</h2>
          <p className="topology__subtitle">
            Flujo gRPC desde cada agente hacia el servidor central, persistencia en InfluxDB y canal WebSocket
          </p>
        </div>
        <div className="topology__legend" aria-hidden="true">
          <span className="topology__legend-item">
            <span className="topology__legend-dot topology__legend-dot--grpc" />
            Lotes gRPC (5 s)
          </span>
          <span className="topology__legend-item">
            <span className="topology__legend-dot topology__legend-dot--ws" />
            Flujo en vivo (/ws/live)
          </span>
        </div>
      </div>

      <svg
        className="topology__svg"
        viewBox="0 0 1140 370"
        role="img"
        aria-label="Mapa isométrico 3D del flujo de señales desde los nodos activos hacia el servidor central, InfluxDB, API y panel web"
      >
        <defs>
          {/* Patrón de rejilla isométrica sutil en el plano base */}
          <pattern id="iso-floor-grid" width="48" height="27.71" patternUnits="userSpaceOnUse">
            <path
              className="iso-grid-line"
              d="M0 13.85 L24 0 L48 13.85 L24 27.71 Z"
              fill="none"
            />
          </pattern>

          {/* Resplandor suave para paquetes en tránsito */}
          <filter id="packet-glow" x="-80%" y="-80%" width="260%" height="260%">
            <feGaussianBlur stdDeviation="3.2" result="blur" />
            <feMerge>
              <feMergeNode in="blur" />
              <feMergeNode in="SourceGraphic" />
            </feMerge>
          </filter>
        </defs>

        {/* Plano base isométrico con máscara suave en bordes */}
        <rect className="iso-floor" x="16" y="12" width="1108" height="346" rx="8" fill="url(#iso-floor-grid)" />

        {/* === RUTAS ISOMÉTRICAS === */}
        {/* Servidor -> InfluxDB (persistencia) */}
        <path className="iso-track iso-track--backbone" d={serverToInflux} />
        <path className="iso-track iso-track--flow" d={serverToInflux} />

        {/* InfluxDB -> API (consultas Flux) */}
        <path className="iso-track iso-track--backbone" d={influxToApi} />

        {/* Servidor -> API (canal en vivo WebSocket) */}
        <path
          className={`iso-track iso-track--live ${isLive ? '' : 'iso-track--muted'}`}
          d={serverToApiLive}
        />

        {/* API -> Panel web */}
        <path className="iso-track iso-track--backbone" d={apiToPanel} />
        {isLive && <path className="iso-track iso-track--live-thin" d={apiToPanel} />}

        {/* Rutas de cada nodo hacia Servidor central */}
        {routes.map(({ node, path, lineClass }) => {
          const active = node.status === 'active'
          return (
            <g key={`route-${node.nodeId}`}>
              <path
                className={`iso-track iso-track--${lineClass} ${active ? '' : 'iso-track--inactive'}`}
                d={path}
              />
              {active && (
                <path className={`iso-track-energy iso-track-energy--${lineClass}`} d={path} />
              )}
            </g>
          )
        })}

        {/* === PAQUETES DE DATOS EN TRÁNSITO (con doble pulso escalonado) === */}
        {routes.map(({ node, path, lineClass, delaySec }) => {
          if (node.status !== 'active') {
            return null
          }
          return (
            <g key={`packets-${node.nodeId}`} filter="url(#packet-glow)">
              <circle
                className={`iso-packet iso-packet--${lineClass}`}
                r="4.6"
                style={
                  {
                    offsetPath: `path("${path}")`,
                    animationDelay: `${delaySec.toFixed(2)}s`,
                  } as CSSProperties
                }
              />
              <circle
                className={`iso-packet iso-packet--${lineClass} iso-packet--secondary`}
                r="3.2"
                style={
                  {
                    offsetPath: `path("${path}")`,
                    animationDelay: `${(delaySec - 1.65).toFixed(2)}s`,
                  } as CSSProperties
                }
              />
            </g>
          )
        })}

        {/* Paquetes de persistencia Servidor -> InfluxDB */}
        {hasActiveNodes && (
          <circle
            className="iso-packet iso-packet--backbone"
            r="3.8"
            filter="url(#packet-glow)"
            style={{ offsetPath: `path("${serverToInflux}")` } as CSSProperties}
          />
        )}

        {/* Paquetes en vivo Servidor -> API -> Panel web */}
        {isLive && hasActiveNodes && (
          <g filter="url(#packet-glow)">
            <circle
              className="iso-packet iso-packet--live"
              r="4.4"
              style={{ offsetPath: `path("${serverToApiLive}")` } as CSSProperties}
            />
            <circle
              className="iso-packet iso-packet--live"
              r="4.2"
              style={
                {
                  offsetPath: `path("${apiToPanel}")`,
                  animationDelay: '-0.9s',
                } as CSSProperties
              }
            />
          </g>
        )}

        {/* === MÓDULOS 3D ISOMÉTRICOS DE CADA NODO === */}
        {routes.map(({ node, x, y, lineClass }) => {
          const active = node.status === 'active'
          const cpuHeight = Math.max(4, Math.min(24, (node.cpuPct / 100) * 24))
          return (
            <g
              key={`node-${node.nodeId}`}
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
              {/* Onda de latido sobre el suelo */}
              {active && (
                <ellipse
                  className={`iso-ping iso-ping--${lineClass}`}
                  cx={x}
                  cy={y + 8}
                  rx="38"
                  ry="20"
                />
              )}
              {/* Sombra de contacto */}
              <ellipse className="iso-shadow" cx={x} cy={y + 11} rx="38" ry="18" />

              {/* Bloque base del servidor del nodo */}
              <g className="iso-node__lift">
                <IsoPrism
                  cx={x}
                  cy={y + 4}
                  rx={34}
                  ry={17}
                  h={16}
                  topClass="iso-face-top"
                  leftClass="iso-face-left"
                  rightClass="iso-face-right"
                />

                {/* Tira LED frontal del estado */}
                <line
                  className={`iso-led ${active ? `iso-led--${lineClass}` : 'iso-led--inactive'}`}
                  x1={x - 24}
                  y1={y + 6}
                  x2={x - 8}
                  y2={y + 14}
                />

                {/* Columna 3D viva proporcional al uso de CPU */}
                {active && (
                  <IsoPrism
                    cx={x + 2}
                    cy={y - 12}
                    rx={11}
                    ry={5.5}
                    h={cpuHeight}
                    topClass={`iso-bar-top iso-bar-top--${lineClass}`}
                    leftClass={`iso-bar-left iso-bar-left--${lineClass}`}
                    rightClass={`iso-bar-right iso-bar-right--${lineClass}`}
                  />
                )}
              </g>

              {/* Etiqueta flotante del nodo */}
              <text className="iso-title" x={x - 48} y={y - 16} textAnchor="end">
                {node.nodeId}
              </text>
              <text className="iso-meta" x={x - 48} y={y + 2} textAnchor="end">
                {active ? `CPU ${formatCpu(node.cpuPct)}` : 'Inactivo'}
              </text>
            </g>
          )
        })}

        {/* === SERVIDOR CENTRAL (torre isométrica de 3 niveles) === */}
        <g className="iso-hub">
          <ellipse className="iso-shadow" cx={server.x} cy={server.y + 24} rx="52" ry="25" />
          <IsoPrism
            cx={server.x}
            cy={server.y + 16}
            rx={44}
            ry={22}
            h={14}
            topClass="iso-hub-top"
            leftClass="iso-hub-left"
            rightClass="iso-hub-right"
          />
          <IsoPrism
            cx={server.x}
            cy={server.y - 2}
            rx={44}
            ry={22}
            h={14}
            topClass="iso-hub-top"
            leftClass="iso-hub-left"
            rightClass="iso-hub-right"
          />
          <IsoPrism
            cx={server.x}
            cy={server.y - 20}
            rx={44}
            ry={22}
            h={14}
            topClass="iso-hub-top-accent"
            leftClass="iso-hub-left"
            rightClass="iso-hub-right"
          />
          {/* Indicadores activos de la torre central */}
          <line className="iso-led iso-led--b" x1={server.x - 32} y1={server.y + 14} x2={server.x - 10} y2={server.y + 25} />
          <line className="iso-led iso-led--d" x1={server.x - 32} y1={server.y - 4} x2={server.x - 10} y2={server.y + 7} />
          <text className="iso-title" x={server.x} y={server.y - 68} textAnchor="middle">
            Servidor central
          </text>
          <text className="iso-meta" x={server.x} y={server.y - 51} textAnchor="middle">
            ingesta-grpc
          </text>
        </g>

        {/* === INFLUXDB (cilindro 3D de series temporales) === */}
        <g>
          <ellipse className="iso-shadow" cx={influx.x} cy={influx.y + 16} rx="36" ry="17" />
          <IsoCylinder cx={influx.x} cy={influx.y + 8} rx={30} ry={14} h={34} />
          <text className="iso-title" x={influx.x} y={influx.y - 48} textAnchor="middle">
            InfluxDB
          </text>
          <text className="iso-meta" x={influx.x} y={influx.y - 31} textAnchor="middle">
            retención 30 d
          </text>
        </g>

        {/* === API CONSULTA (pasarela REST + WebSocket) === */}
        <g>
          <ellipse className="iso-shadow" cx={api.x} cy={api.y + 16} rx="42" ry="20" />
          <IsoPrism
            cx={api.x}
            cy={api.y + 8}
            rx={36}
            ry={18}
            h={22}
            topClass="iso-face-top"
            leftClass="iso-face-left"
            rightClass="iso-face-right"
          />
          <line
            className={`iso-led ${isLive ? 'iso-led--d' : 'iso-led--inactive'}`}
            x1={api.x - 24}
            y1={api.y + 8}
            x2={api.x - 6}
            y2={api.y + 17}
          />
          <text className="iso-title" x={api.x} y={api.y + 46} textAnchor="middle">
            API
          </text>
          <text className="iso-meta" x={api.x} y={api.y + 63} textAnchor="middle">
            {isLive ? 'REST · WS en vivo' : 'REST'}
          </text>
        </g>

        {/* === PANEL WEB (terminal isométrico final) === */}
        <g>
          <ellipse className="iso-shadow" cx={panel.x} cy={panel.y + 18} rx="42" ry="20" />
          <IsoPrism
            cx={panel.x}
            cy={panel.y + 10}
            rx={36}
            ry={18}
            h={10}
            topClass="iso-face-top"
            leftClass="iso-face-left"
            rightClass="iso-face-right"
          />
          {/* Pantalla iluminada sobre la base */}
          <polygon
            className={`iso-screen ${isLive ? 'iso-screen--live' : ''}`}
            points={`${panel.x},${panel.y - 12} ${panel.x + 26},${panel.y + 1} ${panel.x},${panel.y + 14} ${panel.x - 26},${panel.y + 1}`}
          />
          <text className="iso-title" x={panel.x} y={panel.y - 30} textAnchor="middle">
            Panel web
          </text>
          <text className="iso-meta" x={panel.x} y={panel.y - 13} textAnchor="middle">
            {isLive ? 'sincronizado' : 'solo consulta'}
          </text>
        </g>

        {/* Etiqueta contextual del canal en vivo */}
        <text className="iso-rail-caption" x="668" y="274" textAnchor="middle">
          {isLive ? 'datos en vivo (/ws/live)' : 'canal en vivo inactivo'}
        </text>
      </svg>
    </section>
  )
}
