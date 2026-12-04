<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/identidad/logo-oscuro.svg">
    <img src="docs/identidad/logo.svg" alt="Logo del sistema: tres líneas que convergen en una estación" width="150">
  </picture>
</p>

<h1 align="center">Telemetría URU</h1>

<p align="center">
  Sistema distribuido para el monitoreo y análisis de métricas de rendimiento en entornos cliente-servidor
  <br>
  <a href="https://telemetria-uru.tech">telemetria-uru.tech</a>
</p>

Un agente en cada nodo mide el hardware, la red y las peticiones del servicio que corre ahí, sin modificar ese servicio.
Un servidor central recibe las mediciones, las guarda y avisa si un nodo deja de responder. Todo se ve en vivo en un
tablero web.

> **Trabajo Especial de Grado**, Universidad Rafael Urdaneta. Las capturas son de un ensayo del laboratorio, no
> resultados de la investigación: las mediciones de la Fase 4 están pendientes.

![Vista general: el recorrido en vivo de las métricas y el estado de cada nodo](docs/img/vista-general.png)

| Detalle de un nodo | Consumo del propio agente |
|---|---|
| ![Detalle de un nodo](docs/img/detalle.png) | ![Overhead del agente](docs/img/overhead.png) |

## Características

<table width="100%">
<tr>
<td valign="top" width="65%">

- **Mapa en vivo**: cada punto que viaja es un lote que el servidor acaba de recibir, y la altura de cada columna es el
  uso de CPU del nodo.
- **14 variables por nodo**: CPU, carga, memoria, discos, red, latencia, peticiones, errores, estado y el consumo del
  propio agente.
- **Mide el servicio sin tocarlo**: observa el tráfico HTTP/1.1 y gRPC sin cifrar de los puertos que se le indican.
- **Detecta caídas**: un nodo pasa a inactivo tras 15 s sin latidos, y el registro dice cuánto tardó en volver.
- **No pierde datos en un corte**: el agente guarda hasta una hora de lotes y los reenvía al reconectar.
- **Se vigila a sí mismo**: compara su CPU, memoria y ancho de banda con los objetivos de la tesis: menos de 2 %, 50 MB
  y 1 % del enlace.
- **Historial de 30 días** con ventanas de 5 min, 1 h, 24 h o el rango que se elija.
- Tablero en claro y oscuro, para computadora y teléfono.

</td>
<td valign="top" align="center" width="35%">
<img src="docs/img/movil.png" alt="El tablero en un teléfono" width="240">
</td>
</tr>
</table>

## Cómo funciona

```mermaid
flowchart LR
  subgraph nodos["Cada nodo"]
    servicio["Servicio observado"] -. "tráfico HTTP/1.1 y gRPC" .-> agente["agente-telemetria"]
    sistema["/proc y red"] --> agente
  end
  subgraph servidor["Servidor central"]
    ingesta["ingesta-grpc"] --> influx[("InfluxDB")]
    ingesta -- "en vivo" --> api["api-consulta"]
    influx -- "historial" --> api
  end
  agente -- "lotes y latidos cada 5 s (gRPC)" --> ingesta
  api -- "REST y WebSocket" --> tablero["Tablero web"]
```

1. El **agente** toma muestras, las agrupa en lotes de 5 s y los envía por gRPC. Aparte, manda un latido cada 5 s.
2. **`ingesta-grpc`** valida cada lote, lo guarda en InfluxDB y lo pasa al canal en vivo. También vigila los latidos.
3. **`api-consulta`** entrega el historial por REST y las novedades por WebSocket.
4. El **tablero** carga primero el estado de los nodos, después las series, y se actualiza solo.

El agente y el servidor están en Rust, el tablero en React, y el contrato entre ellos en
[Protocol Buffers](proto/telemetry/v1/telemetry.proto).

## Inicio rápido

Con Docker, en cualquier computadora. Levanta el sistema completo con dos agentes simulados:

```bash
git clone https://github.com/telemetria-uru/sistema-telemetria.git
cd sistema-telemetria
cp .env.example .env      # cambiar la contraseña y el token de InfluxDB
docker compose --env-file .env -f deploy/docker-compose.yml up --build -d
```

El tablero queda en **http://localhost:3000**. La primera vez tarda varios minutos, porque compila el proyecto.

Para detenerlo:

```bash
docker compose --env-file .env -f deploy/docker-compose.yml down      # con -v borra también los datos
```

## Montarlo con nodos reales

1. **Servidor central**: los mismos pasos, pero sin los agentes simulados:

   ```bash
   docker compose --env-file .env -f deploy/docker-compose.yml up --build -d influxdb ingesta-grpc api-consulta dashboard
   ```

2. **Cada nodo**: instalar el agente en un Linux que llegue al puerto 50051 del servidor. Los pasos están en la
   [guía del agente](docs/agente.md).
3. Abrir el tablero: cada nodo aparece solo con su primer latido.

> El tablero y la API no piden contraseña, y la ingesta viaja sin cifrar. Deben quedarse en una red privada. Para verlos
> desde internet, el laboratorio usa un [túnel con acceso por correo](deploy/aws/README.md#acceso-desde-internet).

| Puerto | Servicio | Quién lo necesita |
|---|---|---|
| 3000 | Tablero | Quien lo consulta |
| 8080 | `api-consulta` (REST y WebSocket) | El tablero |
| 50051 | `ingesta-grpc` | Los agentes |
| 8086 | InfluxDB | Solo el servidor |

## Laboratorio

Un servidor y cinco nodos en AWS, que se crean y se borran con un script. Los nodos ejecutan una versión distribuida de
Gacetín, un lector de noticias, que es la aplicación observada:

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

Los motivos del reparto están en [gacetin-distribuido](https://github.com/telemetria-uru/gacetin-distribuido).

## Documentación

| Documento | Contenido |
|---|---|
| [Agente](docs/agente.md) | Compilarlo, configurarlo y prepararlo en cada nodo |
| [Entorno con Docker](deploy/README.md) | Servicios, variables y agentes simulados |
| [Laboratorio en AWS](deploy/aws/README.md) | Crear, desplegar, publicar y borrar; costo y seguridad |
| [Desarrollo](docs/desarrollo.md) | Requisitos, comprobaciones del CI y tablero en local |
| [Herramientas de medición](lab/README.md) | Observador externo y comparación de precisión |
| [Identidad visual](docs/identidad/README.md) | Logo, paleta y tipografía |
| [Cómo contribuir](CONTRIBUTING.md) | Ramas, commits y pull requests |

## Estructura del proyecto

```
proto/       contrato gRPC y código generado que comparten el agente y el servidor
agent/       agente del nodo: recolectores, interceptor, búfer y cliente gRPC
server/      ingesta-grpc (ingesta, latidos y agregación) y api-consulta (REST y WebSocket)
dashboard/   tablero web en React
deploy/      Docker Compose y laboratorio en AWS
lab/         herramientas para medir en la Fase 4
docs/        guías, diagramas de la tesis, capturas e identidad visual
.github/     integración continua
```

## Autores

[Marcelo Perozo](https://marcelopcx.me) y [Andrés Arrias](https://andresarrias.me). Tutor: Ing. Rafael Andrés Mata Ramos.

---

<p align="center"><em>Dedicated to Javier Pérez (@kaucrow)</em></p>
