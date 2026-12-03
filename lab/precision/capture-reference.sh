#!/usr/bin/env bash
# Registra CPU, RAM y red del nodo con sar, cada 1 s. Se ejecuta en el nodo, a la vez que el agente.
set -euo pipefail
export LC_ALL=C

if [[ $# -ne 3 || ! $2 =~ ^[1-9][0-9]*$ ]]; then
  echo "usage: capture-reference.sh <iface> <seconds> <output-dir>" >&2
  exit 2
fi
iface=$1 seconds=$2 out=$3

command -v sar >/dev/null || { echo "sar not found: install the sysstat package" >&2; exit 1; }
[[ -e /sys/class/net/$iface ]] || { echo "network interface $iface does not exist" >&2; exit 1; }
# sar añade datos a un archivo existente: mezclaría dos capturas.
[[ ! -e $out/sar.bin ]] || { echo "$out already has a capture" >&2; exit 1; }

mkdir -p "$out"
awk '/^MemTotal:/ { print $2 }' /proc/meminfo > "$out/mem_total_kb"
sar -o "$out/sar.bin" 1 "$seconds" > /dev/null

# La primera columna es el nombre real del equipo: no se guarda en los CSV.
export_csv() { sadf -d -U "$out/sar.bin" -- "$@" | sed 's/^# hostname;/# /; t; s/^[^;]*;//'; }
export_csv -u ALL > "$out/cpu.csv"
export_csv -r > "$out/memory.csv"
export_csv -n DEV --iface="$iface" > "$out/net.csv"
echo "reference saved in $out" >&2
