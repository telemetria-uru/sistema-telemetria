# Observador externo de recursos del agente (sección 3.4 · issue #38)

Herramienta independiente en Python 3 (solo biblioteca estándar) que mide desde fuera del proceso `agente-telemetria` su consumo de CPU, memoria residente (RSS) y tráfico TCP hacia el servidor central cada ~1 s, registrándolo en CSV para el análisis de la Fase 4.

## Qué mide

- **CPU (`cpu_pct`):** porcentaje respecto a la capacidad total del nodo (0 a 100), calculado con `/proc/<pid>/stat` y `/proc/stat`.
- **Memoria (`rss_bytes`, `rss_mb`):** `VmRSS` desde `/proc/<pid>/status`.
- **Red (`tx_bytes_delta`, `rx_bytes_delta`, `telemetry_kbps`):** incremento de `bytes_sent` y `bytes_received` reportados por `ss -tinp` para el PID del agente hacia el puerto del servidor central (`50051` por defecto).

> Nota: para que `ss -tinp` muestre el campo `pid=` del proceso del agente, ejecuta el observador con el mismo usuario que corre `agente-telemetria` o con permisos de lectura de sockets (`CAP_NET_ADMIN` / `sudo`).

## Uso

```sh
# Observar el proceso agente-telemetria por nombre y guardar en CSV durante 1800 s (30 min):
python3 lab/observer/observer.py \
  --process-name agente-telemetria \
  --node-id nodo-1 \
  --server-port 50051 \
  --interval 1.0 \
  --duration 1800 \
  --output /tmp/observer-nodo-1.csv

# O indicando un PID concreto:
python3 lab/observer/observer.py --pid 1234 --node-id nodo-1 --output /tmp/observer-nodo-1.csv
```

## Pruebas

```sh
python3 -m unittest discover -s lab/observer -v
```
