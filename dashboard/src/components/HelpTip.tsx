// Botón «?» con una explicación breve. El popover nativo se cierra con Esc o al pulsar fuera.

import { useId } from 'react'
import type { CSSProperties } from 'react'

interface HelpTipProps {
  label: string
  children: string
}

export function HelpTip({ label, children }: HelpTipProps) {
  const id = useId()
  const anchor = `--help-${id.replace(/[^a-zA-Z0-9]/g, '')}`
  return (
    <>
      <button
        type="button"
        className="help-tip"
        aria-label={label}
        popoverTarget={id}
        style={{ anchorName: anchor } as CSSProperties}
      >
        ?
      </button>
      <div
        id={id}
        popover="auto"
        className="help-tip__bubble"
        style={{ positionAnchor: anchor } as CSSProperties}
      >
        {children}
      </div>
    </>
  )
}
