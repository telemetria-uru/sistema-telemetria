// Color de línea de cada nodo: el mismo en el mapa, las tarjetas, los eventos y las gráficas.

const LINE_COLORS = [
  'var(--line-a)',
  'var(--line-b)',
  'var(--line-c)',
  'var(--line-d)',
  'var(--line-e)',
] as const

export function nodeLineColor(index: number): string {
  return index < 0 ? 'var(--mute)' : (LINE_COLORS[index % LINE_COLORS.length] ?? 'var(--line-b)')
}
