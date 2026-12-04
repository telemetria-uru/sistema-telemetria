// Gráfico SVG multiserie reutilizable con línea de umbral opcional (Figuras 4.14 y 4.15).

import type { NamedSeries, SeriesPoint } from '../types/telemetry'

interface ThresholdLine {
  value: number
  label: string
}

interface MultiSeriesChartProps {
  title: string
  subtitle?: string
  unit: string
  series: NamedSeries[]
  threshold?: ThresholdLine
  minY?: number
  maxY?: number
  // La leyenda muestra la media de la ventana en vez del último valor (series que son 0 casi siempre).
  legendMean?: boolean
}

function legendValue(points: SeriesPoint[], useMean: boolean): number | undefined {
  if (!useMean) {
    return points[points.length - 1]?.value
  }
  return points.length > 0
    ? points.reduce((sum, pt) => sum + pt.value, 0) / points.length
    : undefined
}

// Paleta de cinco líneas de telemetria-uru.tech (azul, rojo, verde, ámbar, violeta).
const PALETTE = [
  'var(--line-b)',
  'var(--line-a)',
  'var(--line-d)',
  'var(--line-c)',
  'var(--line-e)',
  'var(--ink)',
]
const WIDTH = 420
const HEIGHT = 156
const PAD_LEFT = 42
const PAD_RIGHT = 14
const PAD_TOP = 14
const PAD_BOTTOM = 24

function dashArrayFor(style?: 'solid' | 'dashed' | 'dotted'): string | undefined {
  if (style === 'dashed') {
    return '6 4'
  }
  if (style === 'dotted') {
    return '2 4'
  }
  return undefined
}

function formatAxisTime(timestampMs: number, includeSeconds: boolean): string {
  return new Date(timestampMs).toLocaleTimeString('es-VE', {
    hour12: false,
    hour: '2-digit',
    minute: '2-digit',
    ...(includeSeconds ? { second: '2-digit' } : {}),
  })
}

export function MultiSeriesChart({
  title,
  subtitle,
  unit,
  series,
  threshold,
  minY = 0,
  maxY,
  legendMean = false,
}: MultiSeriesChartProps) {
  const plotWidth = WIDTH - PAD_LEFT - PAD_RIGHT
  const plotHeight = HEIGHT - PAD_TOP - PAD_BOTTOM

  // Calcular extremos con bucles explícitos para evitar desbordamiento de pila en ventanas de 24 h (#69).
  let pointCount = 0
  let rawMax = Math.max(minY + 1, threshold ? threshold.value * 1.25 : 0)
  let minT = Number.POSITIVE_INFINITY
  let maxT = Number.NEGATIVE_INFINITY

  for (const s of series) {
    for (const pt of s.points) {
      pointCount += 1
      if (pt.value > rawMax) {
        rawMax = pt.value
      }
      if (pt.timestampMs < minT) {
        minT = pt.timestampMs
      }
      if (pt.timestampMs > maxT) {
        maxT = pt.timestampMs
      }
    }
  }

  if (pointCount === 0) {
    minT = 0
    maxT = 1
  }

  const resolvedMaxY = maxY ?? rawMax
  const ySpan = Math.max(1e-6, resolvedMaxY - minY)
  const tSpan = Math.max(1, maxT - minT)
  const includeSeconds = tSpan < 10 * 60 * 1000

  const projectX = (ts: number) =>
    pointCount <= 1 || maxT === minT
      ? PAD_LEFT + plotWidth / 2
      : PAD_LEFT + ((ts - minT) / tSpan) * plotWidth

  const projectY = (val: number) => {
    const clamped = Math.min(resolvedMaxY, Math.max(minY, val))
    return PAD_TOP + plotHeight - ((clamped - minY) / ySpan) * plotHeight
  }

  const timeTicks =
    pointCount > 0 && maxT > minT
      ? [
          { ts: minT, x: PAD_LEFT, anchor: 'start' as const },
          { ts: Math.round((minT + maxT) / 2), x: PAD_LEFT + plotWidth / 2, anchor: 'middle' as const },
          { ts: maxT, x: WIDTH - PAD_RIGHT, anchor: 'end' as const },
        ]
      : pointCount > 0
        ? [{ ts: minT, x: PAD_LEFT + plotWidth / 2, anchor: 'middle' as const }]
        : []

  return (
    <article className="chart-card">
      <header className="chart-card__head">
        <div>
          <h3 className="chart-card__title">{title}</h3>
          {subtitle && <p className="chart-card__subtitle">{subtitle}</p>}
        </div>
        {threshold && <span className="chart-card__threshold">{threshold.label}</span>}
      </header>

      {pointCount === 0 ? (
        <div className="chart-card__empty" role="img" aria-label={`${title}: sin datos`}>
          Sin muestras en la ventana seleccionada
        </div>
      ) : (
        <svg
          className="chart-svg"
          viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
          role="img"
          aria-label={title}
        >
          {/* Rejilla horizontal de referencia */}
          {[0, 0.5, 1].map((ratio) => {
            const val = minY + ySpan * ratio
            const y = projectY(val)
            return (
              <g key={ratio}>
                <line
                  className="chart-svg__grid"
                  x1={PAD_LEFT}
                  y1={y}
                  x2={WIDTH - PAD_RIGHT}
                  y2={y}
                />
                <text className="chart-svg__axis" x={PAD_LEFT - 6} y={y + 3} textAnchor="end">
                  {val >= 100 ? val.toFixed(0) : val.toFixed(1)}
                </text>
              </g>
            )
          })}

          {/* Marcas de hora en el eje horizontal (#69) */}
          {timeTicks.map((tick) => (
            <text
              key={`${tick.anchor}-${tick.ts}`}
              className="chart-svg__axis"
              x={tick.x}
              y={HEIGHT - 4}
              textAnchor={tick.anchor}
            >
              {formatAxisTime(tick.ts, includeSeconds)}
            </text>
          ))}

          {threshold && (
            <line
              className="chart-svg__threshold"
              x1={PAD_LEFT}
              y1={projectY(threshold.value)}
              x2={WIDTH - PAD_RIGHT}
              y2={projectY(threshold.value)}
            />
          )}

          {series.map((s, idx) => {
            const color = s.color ?? PALETTE[idx % PALETTE.length] ?? 'var(--line-b)'
            const path = s.points
              .map(
                (pt, pIdx) =>
                  `${pIdx === 0 ? 'M' : 'L'}${projectX(pt.timestampMs).toFixed(1)},${projectY(pt.value).toFixed(1)}`,
              )
              .join(' ')
            const lastPt = s.points[s.points.length - 1]
            return (
              <g key={s.id}>
                <path
                  d={path}
                  fill="none"
                  stroke={color}
                  strokeWidth="2.1"
                  strokeDasharray={dashArrayFor(s.strokeStyle)}
                  strokeLinecap="round"
                  strokeLinejoin="round"
                />
                {lastPt && (
                  <circle
                    className="chart-svg__station"
                    cx={projectX(lastPt.timestampMs)}
                    cy={projectY(lastPt.value)}
                    r="3.2"
                    stroke={color}
                  />
                )}
              </g>
            )
          })}
        </svg>
      )}

      {series.length > 0 && (
        <ul className="chart-legend" aria-label={`Leyenda de ${title}`}>
          {series.map((s, idx) => {
            const color = s.color ?? PALETTE[idx % PALETTE.length] ?? '#0f62fe'
            const value = legendValue(s.points, legendMean)
            return (
              <li key={s.id} className="chart-legend__item">
                <span className="chart-legend__swatch" style={{ backgroundColor: color }} />
                <span>{s.label}</span>
                {value !== undefined && (
                  <strong className="mono">
                    {legendMean && 'media '}
                    {value.toFixed(1).replace('.', ',')} {unit}
                  </strong>
                )}
              </li>
            )
          })}
        </ul>
      )}
    </article>
  )
}
