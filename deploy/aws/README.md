# Laboratorio en AWS (issue #37)

Servidor central y cinco nodos en una red privada de AWS (`us-east-2`), creados y borrados juntos con CloudFormation.

| Máquina | Tipo | vCPU / RAM | IP privada |
|---|---|---|---|
| `servidor` | m7i-flex.large | 2 / 8 GiB | 10.20.0.10 |
| `nodo-1` | c7i-flex.large | 2 / 4 GiB | 10.20.0.11 |
| `nodo-2`, `nodo-3` | t3.small | 2 / 2 GiB | 10.20.0.12 y .13 |
| `nodo-4`, `nodo-5` | t3.micro | 2 / 1 GiB | 10.20.0.14 y .15 |

## Requisitos

AWS CLI 2, `ssh` y una sesión iniciada: `aws login --profile telemetria --region us-east-2` (caduca en unas 12 h).

## Uso

```bash
./lab.sh create mini        # ensayo: servidor y nodo-5
./lab.sh create             # laboratorio completo
./lab.sh deploy-server origin/develop
./lab.sh deploy-node nodo-5 ruta/agente-telemetria 8080
./lab.sh tunnel             # dashboard en http://localhost:3000
./lab.sh publish all        # panel. y gacetin.telemetria-uru.tech para los correos autorizados
./lab.sh status             # máquinas y crédito restante
./lab.sh stop               # al terminar la jornada
./lab.sh start
./lab.sh delete             # borra también los datos medidos
```

El agente debe compilarse para x86_64 y sin depender de la glibc de la máquina:

```bash
docker run --rm -v "$PWD":/src -w /src -e CARGO_TARGET_DIR=/src/target/lab \
  -e CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld rust:1.95-slim-trixie \
  sh -c 'rustup target add x86_64-unknown-linux-musl &&
         cargo build --release --locked -p agent --target x86_64-unknown-linux-musl'
```

## Costo

Completo y encendido: unos 0,27 USD por hora. Los discos cobran aunque las máquinas estén apagadas: unos 8,80 USD al mes.
Cada máquina se apaga sola 4 h después de encenderse; `./lab.sh extend 8` lo pospone a 8 h desde ese momento.
Antes de una prueba larga hay que extenderlo, o la prueba se cortará.

Los nodos t3 usan créditos de CPU en modo `unlimited`: con carga alta sostenida no se frenan, pero AWS cobra el exceso
(0,05 USD por vCPU y hora).

## Seguridad

- Ningún puerto está abierto a internet. SSH entra por EC2 Instance Connect Endpoint, que exige credenciales de AWS, y
  el dashboard e InfluxDB se ven por túnel. La IP pública de cada máquina solo sirve para descargar paquetes.
- Solo los nodos pueden llegar al puerto 50051 del servidor. Ese tráfico va sin cifrar dentro de la red privada.
- Las claves de InfluxDB se generan en el servidor (`~/lab.env`) y no salen de él.
- El agente corre sin root, con `CAP_NET_RAW` como único permiso extra y solo si observa puertos.

## Acceso desde internet

`./lab.sh publish` conecta el servidor con Cloudflare mediante un túnel de salida. Cloudflare Access pide el correo y
envía un código; solo entran los correos autorizados.

| Comando | `panel.telemetria-uru.tech` | `gacetin.telemetria-uru.tech` |
|---|---|---|
| `./lab.sh publish all` | abierto | abierto (necesita el laboratorio completo) |
| `./lab.sh publish panel` | abierto | cerrado |
| `./lab.sh publish off` | cerrado | cerrado |

- El acceso queda cerrado cada vez que se enciende el servidor, hasta ejecutar `publish`.
- InfluxDB, la ingesta y `/admin` de Gacetín no se publican: `tunnel.yml` lista todo lo que sale.
- Los correos se cambian en Cloudflare: Zero Trust, Access, política «Telemetría: autores y tutor».
- La clave del túnel va en `~/.ssh/telemetria-tunnel.token` (permisos 600), fuera del repositorio. Se obtiene en
  Cloudflare: Zero Trust, Networks, Tunnels, `telemetria-lab`. Quien la tenga puede hacerse pasar por el servidor.

## Antes de medir

- Cerrar Gacetín con `./lab.sh publish panel` (o todo con `off`): las visitas alterarían la carga de los nodos.
- La red no es de 1 Gbps constantes: cada tipo de máquina tiene una velocidad base menor y ráfagas. Hay que medirla con
  `iperf3` y anotarla con los resultados.
- La utilización del enlace (variable 9) se calcula siempre contra 1 Gbps nominal, aunque la velocidad base sea menor.
- Registrar la versión desplegada: `app/DEPLOYED_COMMIT` en el servidor y el `sha256` que muestra `deploy-node`.
