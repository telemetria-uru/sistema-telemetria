# Identidad visual

Es la misma del tablero y de la página pública, [telemetria-uru.tech](https://telemetria-uru.tech). La idea es un mapa de
metro: cada nodo es una línea y todas llegan a la estación central.

## Logo

| Archivo | Uso |
|---|---|
| `logo.svg` | Fondo claro |
| `logo-oscuro.svg` | Fondo oscuro |
| `logo-negro.svg` | Impresión a una tinta |

Dejar alrededor un margen igual al radio de la estación. No girarlo, deformarlo ni cambiarle los colores.

## Paleta

| Token | Claro | Oscuro | Uso |
|---|---|---|---|
| `--line-a` | `#e6261f` | `#ff5048` | Línea del primer nodo |
| `--line-b` | `#0a5cff` | `#4d8bff` | Segundo nodo y acento de la interfaz |
| `--line-c` | `#ffb400` | `#ffc233` | Tercer nodo |
| `--line-d` | `#00a05a` | `#22c07a` | Cuarto nodo |
| `--line-e` | `#8a3ffc` | `#ac7bff` | Quinto nodo |
| `--ink` | `#101114` | `#f3f4f6` | Texto y trazos |
| `--bg` | `#f0f1f3` | `#0e1116` | Fondo |
| `--surface` | `#ffffff` | `#191e26` | Tarjetas |
| `--mute` | `#4d515a` | `#b3b9c4` | Texto secundario |

El estado usa tonos propios, con contraste suficiente para texto: `--ok`, `--warn` y `--danger`. Siempre va acompañado de
una palabra o un icono, porque el rojo y el verde también son colores de nodo.

## Tipografía

[Figtree](https://fonts.google.com/specimen/Figtree) (licencia OFL), incluida en el tablero y sin descargas externas: 800
en títulos, 700 en cifras y 400 a 600 en el resto. Las cifras llevan ancho fijo (`tabular-nums`) para que no salten al
actualizarse.
