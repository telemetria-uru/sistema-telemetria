# Desarrollo

## Requisitos

- Rust mediante [rustup](https://rustup.rs) (la versión se toma de `rust-toolchain.toml`)
- Node.js 24 o posterior
- Docker, para el entorno de integración

No hace falta instalar `protoc`: el contrato se compila con `protox`.

## Tablero en local

Con la API en `localhost:8080` (por ejemplo, la de Docker Compose):

```sh
cd dashboard
npm ci
npm run dev
```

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

El flujo de ramas y pull requests está en [CONTRIBUTING.md](../CONTRIBUTING.md).
