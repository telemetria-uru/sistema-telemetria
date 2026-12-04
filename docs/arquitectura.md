# Arquitectura

El resumen está en el [README](../README.md#cómo-funciona). Aquí están las secuencias completas, que son figuras de la
tesis. Al pulsar una imagen se abre a tamaño completo.

## Operación normal (Figura 4.7)

El agente toma una muestra por segundo y envía un lote cada 5 s. El servidor confirma cada lote, y solo entonces el
agente lo libera. Los latidos van aparte.

[![Secuencia de operación normal](fase-3/fig-4-07-secuencia-operacion.svg)](fase-3/fig-4-07-secuencia-operacion.svg)

## Detección de un nodo caído (Figura 4.8)

Cada latido renueva un plazo de 15 s. Si vence, el servidor marca el nodo como inactivo, lo guarda y avisa al tablero.

[![Secuencia de detección de un nodo caído](fase-3/fig-4-08-secuencia-deteccion.svg)](fase-3/fig-4-08-secuencia-deteccion.svg)

## Recuperación tras un corte (Figura 4.9)

Sin conexión, el agente guarda los lotes y reintenta. Al reconectar los envía en orden, antes que los nuevos. Un lote
repetido no duplica datos.

[![Secuencia de recuperación tras un corte](fase-3/fig-4-09-secuencia-recuperacion.svg)](fase-3/fig-4-09-secuencia-recuperacion.svg)

## Editar los diagramas

Los de `diagramas/` son archivos `.drawio.svg`: se abren y se guardan directamente con [draw.io](https://www.drawio.com).
Los de la tesis se editan en `fase-3/*.drawio` y se vuelven a exportar a SVG, con
fondo blanco para que se lean en modo oscuro.
