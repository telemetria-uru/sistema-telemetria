// Mini-gráfico SVG ligero para la evolución reciente de CPU en las tarjetas de nodo (Figura 4.13).

import { useId } from 'react'
import type { SeriesPoint } from '../types/telemetry'

interface SparklineProps {
  points: SeriesPoint[]
  label: string
  muted?: boolean
}

const WIDTH = 320
const HEIGHT = 52
const PAD_X = 6
const PAD_Y = 6

export function Sparkline({ points, label, muted = false }: SparklineProps) {
  const gradientId = useId()

  if (points.length === 0) {
    return (
      <div className="sparkline sparkline--empty" aria-label={label}>
        <span>Sin muestras</span>
      </div>
    )
  }

  let maxVal = 100
  for (const p of points) {
    if (p.value > maxVal) {
      maxVal = p.value
    }
  }
  const minVal = 0
  const span = Math.max(1, maxVal - minVal)
  const plotW = WIDTH - PAD_X * 2
  const plotH = HEIGHT - PAD_Y * 2

  const coords = points.map((point, index) => {
    const x =
      points.length === 1 ? WIDTH / 2 : PAD_X + (index / (points.length - 1)) * plotW
    const norm = (point.value - minVal) / span
    const y = HEIGHT - PAD_Y - norm * plotH
    return { x, y }
  })

  const linePath = coords
    .map((c, idx) => `${idx === 0 ? 'M' : 'L'}${c.x.toFixed(1)},${c.y.toFixed(1)}`)
    .join(' ')

  const first = coords[0]
  const last = coords[coords.length - 1]
  const areaPath =
    first && last
      ? `${linePath} L${last.x.toFixed(1)},${HEIGHT - PAD_Y} L${first.x.toFixed(1)},${HEIGHT - PAD_Y} Z`
      : ''

  return (
    <svg
      className={`sparkline ${muted ? 'sparkline--muted' : ''}`}
      viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
      role="img"
      aria-label={label}
    >
      <defs>
        <linearGradient id={gradientId} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" className="sparkline__grad-top" />
          <stop offset="100%" className="sparkline__grad-bottom" />
        </linearGradient>
      </defs>
      {/* Líneas de referencia sutiles (50 % y 0 %) */}
      <line
        className="sparkline__midline"
        x1={PAD_X}
        y1={PAD_Y + plotH / 2}
        x2={WIDTH - PAD_X}
        y2={PAD_Y + plotH / 2}
      />
      <line
        className="sparkline__baseline"
        x1={PAD_X}
        y1={HEIGHT - PAD_Y}
        x2={WIDTH - PAD_X}
        y2={HEIGHT - PAD_Y}
      />
      {areaPath && (
        <path className="sparkline__area" d={areaPath} fill={`url(#${gradientId})`} />
      )}
      <path className="sparkline__line" d={linePath} />
      {last && !muted && (
        <circle className="sparkline__pulse" cx={last.x} cy={last.y} r="3" />
      )}
      {last && <circle className="sparkline__dot" cx={last.x} cy={last.y} r="3" />}
    </svg>
  )
}
