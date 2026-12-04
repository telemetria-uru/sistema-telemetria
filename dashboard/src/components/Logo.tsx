// Símbolo del sistema: las líneas de los nodos convergen en la estación central y salen como una sola.
// El mismo dibujo está en public/favicon.svg y docs/identidad/.

export function Logo() {
  return (
    <svg className="logo" viewBox="0 0 40 32" aria-hidden="true">
      <g fill="none" strokeWidth="4.5" strokeLinecap="round" strokeLinejoin="round">
        <path d="M24 16H37" stroke="var(--ink)" />
        <path d="M3 5H9L20 16" stroke="var(--line-a)" />
        <path d="M3 27H9L20 16" stroke="var(--line-d)" />
        <path d="M3 16H20" stroke="var(--line-b)" />
      </g>
      <circle cx="22" cy="16" r="6.5" fill="var(--surface)" stroke="var(--ink)" strokeWidth="4" />
    </svg>
  )
}
