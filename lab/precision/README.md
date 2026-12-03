# Precisión frente a la herramienta de referencia (issue #41)

Calcula el error relativo de las variables 1 (CPU), 3 (RAM) y 8 (red) del agente frente a `sar`, del paquete `sysstat`.
La meta de la Tabla 4.2 es un error menor a 5 %.

## Uso

1. En cada nodo, con el agente y la carga en marcha, registrar la referencia (aquí, 30 min):

   ```sh
   sudo apt install sysstat
   ./capture-reference.sh eth0 1800 referencia-nodo-1
   ```

2. Descargar de InfluxDB lo que midió el agente en ese mismo tramo. `INFLUXDB_URL`, `INFLUXDB_ORG` e `INFLUXDB_BUCKET` son opcionales:

   ```sh
   read -rs INFLUXDB_TOKEN && export INFLUXDB_TOKEN
   ./export-agent.sh nodo-1 eth0 referencia-nodo-1 > agente-nodo-1.csv
   ```

3. Comparar. El último argumento, opcional, son los segundos de cada bloque (60 si no se indica):

   ```sh
   cargo run --release --locked -p lab-precision -- nodo-1 referencia-nodo-1 agente-nodo-1.csv
   ```

El resultado es un CSV con una fila por métrica. El programa termina con código 1 si alguna no cumple la meta o no tiene datos.

## Cómo se compara

- **Por bloques de 60 s.** El agente y `sar` leen una vez por segundo, pero en instantes distintos. Con carga variable, comparar segundo a segundo contaría ese desfase como error de medición.
- **`mean_error_pct`** es el promedio del error relativo de los bloques y decide `meets_target`. `max_error_pct` es el del peor bloque.
- **`skipped`** cuenta los bloques con menos del 90 % de las muestras o con la referencia en cero.
- **Mismas definiciones.** CPU: todo menos `%idle` e `%iowait`. RAM: total menos disponible, como `free`; `kbmemused` de `sar` resta la caché de otra forma y no sirve para comparar.
- **Mismas unidades.** `ram_used_mb` está en MiB, y los Mbps son 10⁶ bits por segundo.

`export-agent.sh` usa los nombres de la Tabla 4.9 (`node`, `core=total`, `usage_pct`).

`sar.bin` guarda el nombre real del equipo. Los CSV no, pero tampoco se suben al repositorio.

## Pruebas

```sh
cargo test -p lab-precision --locked
```
