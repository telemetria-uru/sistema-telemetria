#!/usr/bin/env bash
# Descarga de InfluxDB lo que midió el agente durante la captura de referencia (esquema de la Tabla 4.9).
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo "usage: INFLUXDB_TOKEN=... export-agent.sh <node> <iface> <reference-dir> > agent.csv" >&2
  exit 2
fi
node=$1 iface=$2 reference=$3
: "${INFLUXDB_TOKEN:?INFLUXDB_TOKEN is required}"
url=${INFLUXDB_URL:-http://127.0.0.1:8086}
org=${INFLUXDB_ORG:-telemetria-uru}
bucket=${INFLUXDB_BUCKET:-telemetry}

# Estos valores van dentro de la consulta: solo se admiten caracteres que no pueden cerrarla.
for value in "$node" "$iface" "$bucket"; do
  [[ $value =~ ^[A-Za-z0-9._@:-]+$ ]] || { echo "invalid name: $value" >&2; exit 2; }
done

start=$(awk -F';' '!/^#/ { print $2; exit }' "$reference/cpu.csv")
stop=$(awk -F';' '!/^#/ { last = $2 } END { print last + 1 }' "$reference/cpu.csv")
[[ $start =~ ^[0-9]+$ ]] || { echo "no readings in $reference/cpu.csv" >&2; exit 1; }

# El token va por un descriptor y no como argumento, que se vería en la lista de procesos.
curl --fail-with-body --silent --show-error --max-time 120 \
  --url-query "org=$org" "$url/api/v2/query" \
  -H @<(printf 'Authorization: Token %s\n' "$INFLUXDB_TOKEN") \
  -H 'Content-Type: application/vnd.flux' -H 'Accept: application/csv' \
  --data-binary @- <<FLUX
from(bucket: "$bucket")
  |> range(start: $start, stop: $stop)
  |> filter(fn: (r) => r.node == "$node")
  |> filter(fn: (r) =>
    (r._measurement == "cpu" and r.core == "total" and r._field == "usage_pct") or
    (r._measurement == "memory" and r._field == "ram_used_mb") or
    (r._measurement == "net" and r.iface == "$iface" and (r._field == "rx_mbps" or r._field == "tx_mbps")))
  |> map(fn: (r) => ({
    time_ms: int(v: r._time) / 1000000,
    metric: r._measurement + "." + r._field,
    value: r._value,
  }))
  |> group()
FLUX
