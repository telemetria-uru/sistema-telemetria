#!/usr/bin/env python3
"""Observador externo de recursos del proceso agente-telemetria (sección 3.4, issue #38).

Registra aproximadamente cada segundo CPU (% del nodo), memoria residente (RSS) y
tráfico de red del proceso hacia el servidor central en formato CSV, sin modificar
ni instrumentar el agente.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import logging
import os
import re
import signal
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TextIO

LOGGER = logging.getLogger("external_observer")

CSV_COLUMNS = (
    "timestamp_iso",
    "timestamp_ms",
    "node_id",
    "pid",
    "cpu_pct",
    "rss_bytes",
    "rss_mb",
    "tx_bytes_delta",
    "rx_bytes_delta",
    "telemetry_kbps",
)

# Expresiones para extraer PID y contadores de bytes de la salida de `ss -tinp`.
_SS_PID_RE = re.compile(r"pid=(\d+)")
_SS_BYTES_SENT_RE = re.compile(r"\bbytes_sent:(\d+)\b")
_SS_BYTES_RECV_RE = re.compile(r"\bbytes_received:(\d+)\b")


@dataclass(frozen=True)
class ProcessSample:
    """Lectura puntual de recursos externos del proceso observado."""

    timestamp_iso: str
    timestamp_ms: int
    node_id: str
    pid: int
    cpu_pct: float
    rss_bytes: int
    rss_mb: float
    tx_bytes_delta: int
    rx_bytes_delta: int
    telemetry_kbps: float

    def to_csv_row(self) -> list[str]:
        return [
            self.timestamp_iso,
            str(self.timestamp_ms),
            self.node_id,
            str(self.pid),
            f"{self.cpu_pct:.4f}",
            str(self.rss_bytes),
            f"{self.rss_mb:.4f}",
            str(self.tx_bytes_delta),
            str(self.rx_bytes_delta),
            f"{self.telemetry_kbps:.4f}",
        ]


@dataclass(frozen=True)
class NetTotals:
    """Contadores acumulados de bytes enviados y recibidos por sockets TCP del proceso."""

    tx_bytes: int
    rx_bytes: int


def parse_proc_pid_stat(content: str) -> int:
    """Extrae utime + stime (en ticks de reloj) desde /proc/<pid>/stat."""
    # El nombre del proceso va entre paréntesis y puede contener espacios o paréntesis.
    close_paren = content.rfind(")")
    if close_paren == -1:
        raise ValueError("Malformed /proc/<pid>/stat: missing closing parenthesis")

    fields = content[close_paren + 2 :].split()
    # Tras ')', el índice 0 es el estado (campo 3); utime es campo 14 (idx 11) y stime 15 (idx 12).
    if len(fields) < 13:
        raise ValueError("Malformed /proc/<pid>/stat: insufficient fields")

    utime = int(fields[11])
    stime = int(fields[12])
    return utime + stime


def parse_system_cpu_total(content: str) -> int:
    """Extrae el total acumulado de ticks de CPU del sistema desde la primera línea de /proc/stat."""
    for line in content.splitlines():
        if line.startswith("cpu "):
            parts = line.split()[1:]
            if not parts:
                raise ValueError("Malformed /proc/stat: empty cpu line")
            return sum(int(part) for part in parts)
    raise ValueError("Malformed /proc/stat: missing aggregate cpu line")


def parse_proc_status_rss_bytes(content: str) -> int:
    """Extrae VmRSS desde /proc/<pid>/status y lo devuelve en bytes."""
    for line in content.splitlines():
        if line.startswith("VmRSS:"):
            parts = line.split()
            if len(parts) < 2:
                raise ValueError("Malformed VmRSS line in /proc/<pid>/status")
            kib = int(parts[1])
            return kib * 1024
    raise ValueError("Missing VmRSS in /proc/<pid>/status")


def compute_cpu_pct(
    prev_proc_ticks: int,
    curr_proc_ticks: int,
    prev_total_ticks: int,
    curr_total_ticks: int,
) -> float:
    """Calcula el porcentaje de CPU respecto a la capacidad total del nodo (0 a 100)."""
    delta_proc = curr_proc_ticks - prev_proc_ticks
    delta_total = curr_total_ticks - prev_total_ticks
    if delta_proc <= 0 or delta_total <= 0:
        return 0.0
    pct = (delta_proc / delta_total) * 100.0
    return min(100.0, max(0.0, pct))


def parse_ss_socket_bytes(output: str, pid: int, server_port: int | None) -> NetTotals:
    """Suma bytes_sent y bytes_received de la salida de `ss -tinp` para el PID indicado."""
    total_tx = 0
    total_rx = 0
    lines = output.splitlines()
    idx = 0

    while idx < len(lines):
        header = lines[idx]
        pids = [int(match.group(1)) for match in _SS_PID_RE.finditer(header)]
        matches_pid = pid in pids
        matches_port = True

        if matches_pid and server_port is not None:
            # La columna 4 de `ss -tinp` contiene el extremo remoto (ej. 192.168.10.10:50051).
            tokens = header.split()
            peer = tokens[4] if len(tokens) > 4 else ""
            matches_port = peer.endswith(f":{server_port}")

        if matches_pid and matches_port and idx + 1 < len(lines):
            detail = lines[idx + 1]
            sent_match = _SS_BYTES_SENT_RE.search(detail)
            recv_match = _SS_BYTES_RECV_RE.search(detail)
            if sent_match:
                total_tx += int(sent_match.group(1))
            if recv_match:
                total_rx += int(recv_match.group(1))
            idx += 2
            continue

        idx += 1

    return NetTotals(tx_bytes=total_tx, rx_bytes=total_rx)


def compute_net_delta(prev: NetTotals, curr: NetTotals) -> tuple[int, int]:
    """Calcula el incremento de bytes manejando reconexiones o reinicio de sockets sin subdesbordar."""
    tx_delta = curr.tx_bytes - prev.tx_bytes if curr.tx_bytes >= prev.tx_bytes else curr.tx_bytes
    rx_delta = curr.rx_bytes - prev.rx_bytes if curr.rx_bytes >= prev.rx_bytes else curr.rx_bytes
    return tx_delta, rx_delta


def find_pid_by_name(process_name: str, proc_root: Path = Path("/proc")) -> int | None:
    """Busca el PID más reciente cuyo /proc/<pid>/comm coincide con process_name."""
    candidates: list[int] = []
    for entry in proc_root.iterdir():
        if not entry.name.isdigit():
            continue
        comm_file = entry / "comm"
        try:
            comm = comm_file.read_text(encoding="utf-8").strip()
        except OSError:
            continue
        # /proc/<pid>/comm trunca nombres largos a 15 caracteres en Linux.
        if comm == process_name[:15] or comm == process_name:
            candidates.append(int(entry.name))
    return max(candidates) if candidates else None


def read_process_snapshot(
    pid: int,
    server_port: int | None,
    proc_root: Path = Path("/proc"),
) -> tuple[int, int, int, NetTotals]:
    """Lee ticks del proceso, ticks totales del sistema, RSS en bytes y totales de red."""
    proc_stat = (proc_root / str(pid) / "stat").read_text(encoding="utf-8")
    sys_stat = (proc_root / "stat").read_text(encoding="utf-8")
    proc_status = (proc_root / str(pid) / "status").read_text(encoding="utf-8")

    proc_ticks = parse_proc_pid_stat(proc_stat)
    total_ticks = parse_system_cpu_total(sys_stat)
    rss_bytes = parse_proc_status_rss_bytes(proc_status)
    net_totals = read_ss_net_totals(pid, server_port)

    return proc_ticks, total_ticks, rss_bytes, net_totals


def read_ss_net_totals(pid: int, server_port: int | None) -> NetTotals:
    """Consulta los contadores TCP del proceso mediante `ss -tinp`."""
    try:
        result = subprocess.run(
            ["ss", "-tinp"],
            capture_output=True,
            text=True,
            check=False,
            timeout=1.0,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        LOGGER.debug("ss invocation failed: %s", exc)
        return NetTotals(tx_bytes=0, rx_bytes=0)

    if result.returncode != 0:
        LOGGER.debug("ss exited with code %s", result.returncode)
        return NetTotals(tx_bytes=0, rx_bytes=0)

    return parse_ss_socket_bytes(result.stdout, pid, server_port)


def observe_process(
    *,
    pid: int,
    node_id: str,
    interval_s: float,
    duration_s: float | None,
    server_port: int | None,
    output: TextIO,
) -> int:
    """Ejecuta el bucle de muestreo a periodo fijo y escribe las filas CSV."""
    stop_requested = False

    def handle_signal(_signum: int, _frame: object) -> None:
        nonlocal stop_requested
        stop_requested = True

    prev_sigint = signal.getsignal(signal.SIGINT)
    prev_sigterm = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    writer = csv.writer(output)
    writer.writerow(CSV_COLUMNS)
    output.flush()

    samples_written = 0
    try:
        prev_proc_ticks, prev_total_ticks, _, prev_net = read_process_snapshot(pid, server_port)
        start_mono = time.monotonic()
        prev_mono = start_mono
        next_tick = start_mono + interval_s

        while not stop_requested:
            now_mono = time.monotonic()
            if duration_s is not None and (now_mono - start_mono) >= duration_s:
                break

            sleep_for = next_tick - now_mono
            if sleep_for > 0:
                time.sleep(sleep_for)
            if stop_requested:
                break

            tick_mono = time.monotonic()
            dt_s = max(1e-6, tick_mono - prev_mono)
            next_tick += interval_s
            if next_tick < tick_mono:
                # Evita ráfagas de muestras atrasadas si el nodo estuvo saturado.
                next_tick = tick_mono + interval_s

            try:
                curr_proc_ticks, curr_total_ticks, rss_bytes, curr_net = read_process_snapshot(
                    pid, server_port
                )
            except FileNotFoundError:
                LOGGER.warning("observed process pid=%d exited", pid)
                break

            cpu_pct = compute_cpu_pct(
                prev_proc_ticks, curr_proc_ticks, prev_total_ticks, curr_total_ticks
            )
            tx_delta, rx_delta = compute_net_delta(prev_net, curr_net)
            telemetry_kbps = (tx_delta * 8.0) / (dt_s * 1000.0)

            now_utc = dt.datetime.now(dt.timezone.utc)
            sample = ProcessSample(
                timestamp_iso=now_utc.isoformat(),
                timestamp_ms=int(now_utc.timestamp() * 1000),
                node_id=node_id,
                pid=pid,
                cpu_pct=cpu_pct,
                rss_bytes=rss_bytes,
                rss_mb=rss_bytes / (1024.0 * 1024.0),
                tx_bytes_delta=tx_delta,
                rx_bytes_delta=rx_delta,
                telemetry_kbps=telemetry_kbps,
            )
            writer.writerow(sample.to_csv_row())
            output.flush()

            samples_written += 1
            prev_proc_ticks = curr_proc_ticks
            prev_total_ticks = curr_total_ticks
            prev_net = curr_net
            prev_mono = tick_mono
    finally:
        signal.signal(signal.SIGINT, prev_sigint)
        signal.signal(signal.SIGTERM, prev_sigterm)

    return samples_written


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="External resource observer for agente-telemetria (CSV output)."
    )
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--pid", type=int, help="Explicit PID of the process to observe")
    target.add_argument(
        "--process-name",
        default="agente-telemetria",
        help="Process name to resolve via /proc/<pid>/comm (default: agente-telemetria)",
    )
    parser.add_argument(
        "--node-id",
        default=socket.gethostname(),
        help="Node identifier written to each CSV row (default: hostname)",
    )
    parser.add_argument(
        "--server-port",
        type=int,
        default=50051,
        help="Remote telemetry server TCP port to filter network bytes (default: 50051)",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
        help="Sampling interval in seconds (default: 1.0)",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=None,
        help="Optional observation window duration in seconds",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Output CSV file path (default: stdout)",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Log verbosity on stderr (default: INFO)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )

    if args.interval <= 0:
        LOGGER.error("interval must be greater than zero")
        return 2
    if args.duration is not None and args.duration <= 0:
        LOGGER.error("duration must be greater than zero")
        return 2

    pid = args.pid if args.pid is not None else find_pid_by_name(args.process_name)
    if pid is None:
        LOGGER.error("process '%s' not found in /proc", args.process_name)
        return 1

    LOGGER.info(
        "starting external observer node_id=%s pid=%d interval=%.2fs server_port=%s",
        args.node_id,
        pid,
        args.interval,
        args.server_port,
    )

    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("w", encoding="utf-8", newline="") as handle:
            count = observe_process(
                pid=pid,
                node_id=args.node_id,
                interval_s=args.interval,
                duration_s=args.duration,
                server_port=args.server_port,
                output=handle,
            )
    else:
        count = observe_process(
            pid=pid,
            node_id=args.node_id,
            interval_s=args.interval,
            duration_s=args.duration,
            server_port=args.server_port,
            output=sys.stdout,
        )

    LOGGER.info("observer stopped after %d samples", count)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
