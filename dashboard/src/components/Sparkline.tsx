// Mini-gráfico SVG ligero para la evolución reciente de CPU en las tarjetas de nodo (Figura 4.13).

import type { SeriesPoint } from '../types/telemetry'

interface SparklineProps {
  points: SeriesPoint[]
  label: string
  muted?: boolean
}

const WIDTH = 220
const HEIGHT = 42
const PAD_Y = 4

export function Sparkline({ points, label, muted = false }: SparklineProps) {
  if (points.length === 0) {
    return (
      <div className="sparkline sparkline--empty" aria-label={label}>
        <span>Sin muestras en la ventana</span>
      </div>
    )
  }

  const values = points.map((p) => p.value)
  const maxVal = Math.max(100, ...values)
  const minVal = 0
  const span = Math.max(1, maxVal - minVal)

  const coords = points.map((point, index) => {
    const x =
      points.length === 1 ? WIDTH / 2 : (index / (points.length - 1)) * WIDTH
    const norm = (point.value - minVal) / span
    const y = HEIGHT - PAD_Y - norm * (HEIGHT - PAD_Y * 2)
    return { x, y }
  })

  const linePath = coords
    .map((c, idx) => `${idx === 0 ? 'M' : 'L'}${c.x.toFixed(1)},${c.y.toFixed(1)}`)
    .join(' ')

  const first = coords[0]
  const last = coords[coords.length - 1]
  const areaPath =
    first && last
      ? `${linePath} L${last.x.toFixed(1)},${HEIGHT} L${first.x.toFixed(1)},${HEIGHT} Z`
      : ''

  return (
    <svg
      className={`sparkline ${muted ? 'sparkline--muted' : ''}`}
      viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
      preserveAspectRatio="none"
      role="img"
      aria-label={label}
    >
      {areaPath && <path className="sparkline__area" d={areaPath} />}
      <path className="sparkline__line" d={linePath} />
      {last && <circle className="sparkline__dot" cx={last.x} cy={last.y} r="2.6" />}
    </svg>
  )
}
