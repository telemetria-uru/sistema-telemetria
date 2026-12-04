// Barra superior común a las tres vistas del dashboard (Figuras 4.13 a 4.15).

import { useEffect, useRef, useState } from 'react'
import { Logo } from './Logo'
import type {
  DashboardView,
  LiveConnectionState,
  TimeWindow,
} from '../types/telemetry'

interface TopBarProps {
  activeView: DashboardView
  onSelectView: (view: DashboardView) => void
  timeWindow: TimeWindow
  onChangeTimeWindow: (window: TimeWindow) => void
  liveState: LiveConnectionState
}

const VIEW_TABS: ReadonlyArray<{ id: DashboardView; label: string }> = [
  { id: 'overview', label: 'Vista general' },
  { id: 'detail', label: 'Detalle de nodo' },
  { id: 'overhead', label: 'Overhead del agente' },
]

const PRESET_OPTIONS: ReadonlyArray<{ id: '5m' | '1h' | '24h'; label: string }> = [
  { id: '5m', label: '5 min' },
  { id: '1h', label: '1 h' },
  { id: '24h', label: '24 h' },
]

const LIVE_LABELS: Record<LiveConnectionState, string> = {
  live: 'En vivo',
  reconnecting: 'Reconectando',
  disconnected: 'Sin conexión',
  idle: 'Solo consulta',
}

// Formatea un instante en formato compatible con <input type="datetime-local">.
function toLocalDateTimeInput(date: Date): string {
  const pad = (n: number) => String(n).padStart(2, '0')
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`
}

export function TopBar({
  activeView,
  onSelectView,
  timeWindow,
  onChangeTimeWindow,
  liveState,
}: TopBarProps) {
  const [customOpen, setCustomOpen] = useState(false)
  const [customFrom, setCustomFrom] = useState(() =>
    toLocalDateTimeInput(new Date(Date.now() - 60 * 60 * 1000)),
  )
  const [customTo, setCustomTo] = useState(() => toLocalDateTimeInput(new Date()))
  const [customError, setCustomError] = useState<string | null>(null)

  const pickerRef = useRef<HTMLDivElement>(null)

  // El panel flota sobre la página: se cierra con Esc o al pulsar fuera.
  useEffect(() => {
    if (!customOpen) {
      return
    }
    const handlePointerDown = (event: PointerEvent) => {
      if (!pickerRef.current?.contains(event.target as Node)) {
        setCustomOpen(false)
      }
    }
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        setCustomOpen(false)
        pickerRef.current?.querySelector<HTMLElement>('[aria-expanded]')?.focus()
      }
    }
    document.addEventListener('pointerdown', handlePointerDown)
    document.addEventListener('keydown', handleKeyDown)
    return () => {
      document.removeEventListener('pointerdown', handlePointerDown)
      document.removeEventListener('keydown', handleKeyDown)
    }
  }, [customOpen])

  const handleSelectPreset = (preset: '5m' | '1h' | '24h') => {
    setCustomOpen(false)
    setCustomError(null)
    onChangeTimeWindow({ preset })
  }

  const handleApplyCustom = () => {
    const fromMs = Date.parse(customFrom)
    const toMs = Date.parse(customTo)
    if (Number.isNaN(fromMs) || Number.isNaN(toMs) || fromMs >= toMs) {
      setCustomError('La fecha de inicio debe ser anterior a la fecha de fin.')
      return
    }
    setCustomError(null)
    setCustomOpen(false)
    onChangeTimeWindow({ preset: 'custom', from: customFrom, to: customTo })
  }

  return (
    <header className="topbar">
      <div className="topbar__row">
        <div className="topbar__brand">
          <Logo />
          <h1 className="topbar__title">Telemetría · Monitor de nodos</h1>
        </div>

        <nav className="topbar__tabs" aria-label="Vistas del monitor">
          {VIEW_TABS.map((tab) => {
            const isActive = activeView === tab.id
            return (
              <button
                key={tab.id}
                type="button"
                aria-current={isActive ? 'page' : undefined}
                className={`topbar__tab ${isActive ? 'topbar__tab--active' : ''}`}
                onClick={() => onSelectView(tab.id)}
              >
                {tab.label}
              </button>
            )
          })}
        </nav>

        <div className="topbar__controls">
          <div className="window-picker" ref={pickerRef}>
            <div className="window-selector" role="group" aria-label="Ventana de tiempo">
              {PRESET_OPTIONS.map((option) => {
                const isSelected = timeWindow.preset === option.id
                return (
                  <button
                    key={option.id}
                    type="button"
                    aria-pressed={isSelected}
                    className={`window-selector__btn ${isSelected ? 'window-selector__btn--active' : ''}`}
                    onClick={() => handleSelectPreset(option.id)}
                  >
                    {option.label}
                  </button>
                )
              })}
              <button
                type="button"
                aria-expanded={customOpen}
                aria-pressed={timeWindow.preset === 'custom'}
                className={`window-selector__btn ${timeWindow.preset === 'custom' ? 'window-selector__btn--active' : ''}`}
                onClick={() => setCustomOpen((open) => !open)}
              >
                Personalizado ▾
              </button>
            </div>
            {customOpen && (
              <div className="custom-window" role="region" aria-label="Rango personalizado">
                <label className="custom-window__field">
                  <span>Desde</span>
                  <input
                    type="datetime-local"
                    value={customFrom}
                    onChange={(event) => setCustomFrom(event.target.value)}
                  />
                </label>
                <label className="custom-window__field">
                  <span>Hasta</span>
                  <input
                    type="datetime-local"
                    value={customTo}
                    onChange={(event) => setCustomTo(event.target.value)}
                  />
                </label>
                <button type="button" className="custom-window__apply" onClick={handleApplyCustom}>
                  Aplicar
                </button>
                {customError && (
                  <p className="custom-window__error" role="alert">
                    {customError}
                  </p>
                )}
              </div>
            )}
          </div>

          <span
            className={`live-pill live-pill--${liveState}`}
            aria-live="polite"
            data-testid="live-status"
          >
            {liveState === 'live' ? (
              <span className="live-rail" aria-hidden="true">
                <span className="live-rail__dot" />
              </span>
            ) : (
              <span className="live-pill__dot" aria-hidden="true" />
            )}
            {LIVE_LABELS[liveState]}
          </span>
        </div>
      </div>
    </header>
  )
}
