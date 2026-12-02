# sistema-telemetria

Sistema distribuido para el monitoreo y análisis de métricas de rendimiento en entornos cliente-servidor (TEG, URU).

## Estructura

| Directorio | Contenido |
|---|---|
| `proto/` | Contrato `telemetry/v1/telemetry.proto` y crate `telemetry-proto` con el código generado que comparten el agente y el servidor |
| `agent/` | Agente del nodo cliente (binario `agente-telemetria`): recolectores, interceptor, autoobservación, búfer y cliente gRPC |
| `server/` | Servidor central: binarios `ingesta-grpc` (ingesta, heartbeat y agregación) y `api-consulta` (REST y WebSocket) |
| `dashboard/` | Tablero web (SPA en React) |
| `deploy/` | Docker Compose y configuración de InfluxDB para integración y laboratorio |
| `lab/` | Enlace al servicio comercial de prueba y al generador de carga ([gacetin-distribuido](https://github.com/telemetria-uru/gacetin-distribuido)) |
| `docs/` | Fuentes editables de los diagramas |
| `.github/workflows/` | Pipeline de integración continua |

Estado: contrato definido; los binarios y el tablero son solo el punto de partida.

## Requisitos

- Rust mediante [rustup](https://rustup.rs) (la versión se toma de `rust-toolchain.toml`)
- Node.js 24 o posterior
- Docker, para el entorno de integración

No hace falta instalar `protoc`: el contrato se compila con `protox`. El agente lee `/proc`, así que sus
recolectores solo funcionan en Linux; en macOS o Windows se ejecuta dentro de un contenedor.

## Comprobaciones

Las mismas que ejecuta el CI:

```sh
# 1. Contrato
npx @bufbuild/buf@1.75.0 lint

# 2. Agente y servidor
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked

# 3. Dashboard
cd dashboard && npm ci && npm run lint && npm run typecheck && npm test && npm run build
```

## Puertos

| Puerto | Servicio |
|---|---|
| 50051 | `ingesta-grpc` (gRPC) |
| 8086 | InfluxDB |
| 8080 | `api-consulta` (REST y WebSocket) |

El flujo de ramas y pull requests está en [CONTRIBUTING.md](CONTRIBUTING.md).
