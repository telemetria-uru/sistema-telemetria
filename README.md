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

Estado: contrato y agente; los binarios del servidor y el tablero son solo el punto de partida.

## Laboratorio

Un servidor central y cinco nodos. El servidor ejecuta `ingesta-grpc`, `api-consulta`, InfluxDB y el tablero. Cada nodo
ejecuta el agente y una parte de Gacetín distribuido, la aplicación observada:

| Nodo | Qué ejecuta |
|---|---|
| 1 | Frontend de Gacetín, pasarela (la entrada a los servicios) y PostgreSQL |
| 2 | Lectores y segunda copia de fuentes |
| 3 | Fuentes y segunda copia de lectores |
| 4 | Ediciones |
| 5 | Imágenes y segunda copia de ediciones |

El agente es lo único que se repite en los cinco nodos. El frontend de Gacetín no se replica: el tráfico que se mide es el
HTTP que llega a la pasarela y el gRPC entre servicios, y no depende de cuántos frontends haya. Si cae el nodo 1, Gacetín
deja de funcionar, pero el tablero sigue en pie y debe marcar ese nodo como inactivo.

Los motivos del reparto están en el README de [gacetin-distribuido](https://github.com/telemetria-uru/gacetin-distribuido).

## Requisitos

- Rust mediante [rustup](https://rustup.rs) (la versión se toma de `rust-toolchain.toml`)
- Node.js 24 o posterior
- Docker, para el entorno de integración

No hace falta instalar `protoc`: el contrato se compila con `protox`.

## Agente

```sh
cargo build --release -p agent
cp agent/agent.example.toml agent.toml      # ajustar node_id, server_addr, iface y service_ports
sudo setcap cap_net_raw+ep target/release/agente-telemetria
./target/release/agente-telemetria agent.toml
```

- Solo funciona en Linux: lee `/proc` y captura con un socket `AF_PACKET`.
- `CAP_NET_RAW` solo hace falta si `service_ports` no está vacío; no es necesario ejecutarlo como root.
- Cada nodo necesita `sysctl -w net.core.rmem_max=4194304` (permanente en `/etc/sysctl.d/`): con el valor por defecto
  la cola de captura es pequeña y una ráfaga pierde peticiones. El agente avisa al iniciar y cuando pierde datos.
- Debe arrancar **antes** que los clientes del servicio: las conexiones ya abiertas no se analizan. Importa en gRPC,
  que mantiene la misma conexión durante horas.
- `LOG_LEVEL` admite `error`, `warn`, `info`, `debug` y `trace`.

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

Las pruebas del agente contra el núcleo y la red solo existen en Linux. En macOS se ejecutan en un contenedor:

```sh
docker run --rm --cap-add NET_RAW --cap-add NET_ADMIN -v "$PWD":/src -w /src -v telemetria-target:/target \
  -e CARGO_TARGET_DIR=/target rust:1.95-slim-trixie cargo test -p agent
```

## Puertos

| Puerto | Servicio |
|---|---|
| 50051 | `ingesta-grpc` (gRPC) |
| 8086 | InfluxDB |
| 8080 | `api-consulta` (REST y WebSocket) |

El flujo de ramas y pull requests está en [CONTRIBUTING.md](CONTRIBUTING.md).
