# deploy

Entorno de integración con Docker Compose: servidor central, InfluxDB, tablero y agentes simulados.

## Servicios y puertos

| Servicio | Puerto | Descripción |
|---|---|---|
| `influxdb` | `8086` | InfluxDB 2.7 inicializado con bucket `telemetry` y retención de 30 días (Tabla 4.9) |
| `ingesta-grpc` | `50051` | Servicio gRPC de ingesta y `LiveFeedService` |
| `api-consulta` | `8080` | API REST y WebSocket `/ws/live` |
| `dashboard` | `3000` | Tablero web, que también reenvía `/api` y `/ws` a `api-consulta` |
| `agente-simulado-1` / `agente-simulado-2` | — | Agentes simulados conectados a `ingesta-grpc:50051` |

## Uso

1. Copiar la plantilla de variables desde la raíz del repositorio y ajustar los secretos locales (`.env` está excluido de git):

```sh
cp .env.example .env
```

2. Validar la configuración de Compose:

```sh
docker compose --env-file .env -f deploy/docker-compose.yml config
```

3. Construir y levantar el entorno:

```sh
docker compose --env-file .env -f deploy/docker-compose.yml up --build
```

4. Detener y eliminar contenedores (añadir `-v` para borrar el volumen de InfluxDB):

```sh
docker compose --env-file .env -f deploy/docker-compose.yml down
```

Los secretos nunca se versionan; deben vivir en `.env` o `deploy/secrets/`.

## Laboratorio (Fase 4)

En [aws/](aws/README.md) están los scripts para crear, desplegar y borrar el laboratorio en AWS (issue #37).
