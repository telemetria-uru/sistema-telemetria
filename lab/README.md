# lab

El servicio comercial de prueba (HTTP/1.1 y gRPC sin TLS) y su generador de carga están en un repositorio aparte:
[telemetria-uru/gacetin-distribuido](https://github.com/telemetria-uru/gacetin-distribuido). Ver su `DISTRIBUIDO.md`.

## Observador externo (sección 3.4)

En [observer/](observer/README.md) se encuentra el observador externo de CPU, memoria y red del proceso `agente-telemetria` para la Fase 4 (issue #38).

## Precisión (Fase 4)

En [precision/](precision/README.md) está la comparación de las variables 1, 3 y 8 con `sar` (issue #41).
