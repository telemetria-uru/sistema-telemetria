# Agente

`agente-telemetria` se instala en cada nodo que se quiere observar. Solo funciona en Linux: lee `/proc` y captura el
tráfico con un socket `AF_PACKET`.

## Instalación

Con Rust instalado mediante [rustup](https://rustup.rs), desde la raíz del repositorio:

```sh
cargo build --release -p agent
cp agent/agent.example.toml agent.toml
sudo setcap cap_net_raw+ep target/release/agente-telemetria
./target/release/agente-telemetria agent.toml
```

## Configuración

En `agent.toml`:

| Campo | Qué poner |
|---|---|
| `node_id` | Nombre único del nodo |
| `server_addr` | Dirección de `ingesta-grpc`, por ejemplo `http://192.168.10.10:50051` |
| `iface` | Interfaz de red que se mide y se captura |
| `service_ports` | Puertos del servicio observado. Vacío: no mide peticiones |
| `mounts` | Particiones que se miden. Vacío: todas |
| `batch_interval_s` | Segundos entre lotes, de 1 a 10 |
| `buffer_capacity` | Lotes que conserva sin conexión: 720 son una hora con lotes de 5 s |

`LOG_LEVEL` es una variable de entorno y admite `error`, `warn`, `info`, `debug` y `trace`.

## Antes de medir

- `CAP_NET_RAW` solo hace falta si `service_ports` no está vacío. No es necesario ejecutarlo como root.
- Cada nodo necesita `sysctl -w net.core.rmem_max=4194304` (permanente en `/etc/sysctl.d/`): con el valor por defecto
  la cola de captura es pequeña y una ráfaga pierde peticiones. El agente avisa al iniciar y cuando pierde datos.
- Debe arrancar **antes** que los clientes del servicio: las conexiones ya abiertas no se analizan. Importa en gRPC,
  que mantiene la misma conexión durante horas.
- Solo entiende HTTP/1.1 y gRPC sin TLS.

En el laboratorio, `lab.sh deploy-node` lo instala: ver [deploy/aws](../deploy/aws/README.md).
