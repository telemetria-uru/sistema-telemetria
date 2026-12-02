"""Pruebas unitarias y de humo para el observador externo de recursos (#38)."""

from __future__ import annotations

import csv
import io
import os
import unittest

from observer import (
    CSV_COLUMNS,
    NetTotals,
    compute_cpu_pct,
    compute_net_delta,
    observe_process,
    parse_proc_pid_stat,
    parse_proc_status_rss_bytes,
    parse_ss_socket_bytes,
    parse_system_cpu_total,
)


class ObserverParsingTests(unittest.TestCase):
    def test_parse_proc_pid_stat_handles_spaces_and_parentheses_in_comm(self) -> None:
        # Campos 14 (utime=120) y 15 (stime=35) tras el último ')'.
        line = "4242 (agente (sim) 1) S 1 4242 4242 0 -1 4194304 10 0 0 0 120 35 0 0 20 0 1 0 100"
        self.assertEqual(parse_proc_pid_stat(line), 155)

    def test_parse_system_cpu_total_sums_aggregate_row(self) -> None:
        proc_stat = (
            "cpu  100 20 30 400 5 1 2 0 0 0\n"
            "cpu0 50 10 15 200 2 1 1 0 0 0\n"
        )
        self.assertEqual(parse_system_cpu_total(proc_stat), 558)

    def test_parse_proc_status_rss_bytes(self) -> None:
        status = "Name:\tagente-telemetr\nVmPeak:\t120000 kB\nVmRSS:\t24576 kB\n"
        self.assertEqual(parse_proc_status_rss_bytes(status), 24576 * 1024)

    def test_compute_cpu_pct_respects_bounds_and_zero_delta(self) -> None:
        self.assertAlmostEqual(compute_cpu_pct(100, 105, 1000, 1500), 1.0)
        self.assertEqual(compute_cpu_pct(100, 100, 1000, 1500), 0.0)
        self.assertEqual(compute_cpu_pct(100, 120, 1000, 1000), 0.0)
        self.assertEqual(compute_cpu_pct(200, 100, 1000, 1500), 0.0)

    def test_parse_ss_socket_bytes_filters_by_pid_and_server_port(self) -> None:
        sample_ss = "\n".join(
            [
                "State  Recv-Q Send-Q Local Address:Port   Peer Address:Port Process",
                'ESTAB  0      0      10.0.0.2:48210       10.0.0.10:50051   users:(("agente-telemetr",pid=1234,fd=7))',
                "       cubic wscale:7,7 rto:204 bytes_sent:8192 bytes_acked:8192 bytes_received:1024 segs_out:12",
                'ESTAB  0      0      10.0.0.2:48212       10.0.0.10:8080    users:(("agente-telemetr",pid=1234,fd=8))',
                "       cubic wscale:7,7 bytes_sent:99999 bytes_received:99999",
                'ESTAB  0      0      10.0.0.2:49000       10.0.0.10:50051   users:(("other-proc",pid=9999,fd=5))',
                "       cubic wscale:7,7 bytes_sent:50000 bytes_received:50000",
            ]
        )

        totals = parse_ss_socket_bytes(sample_ss, pid=1234, server_port=50051)
        self.assertEqual(totals, NetTotals(tx_bytes=8192, rx_bytes=1024))

    def test_compute_net_delta_handles_socket_reconnect_without_underflow(self) -> None:
        # Incremento normal.
        self.assertEqual(
            compute_net_delta(NetTotals(1000, 200), NetTotals(1600, 350)),
            (600, 150),
        )
        # Reconexión: los contadores del socket nuevo vuelven a empezar desde un valor menor.
        self.assertEqual(
            compute_net_delta(NetTotals(5000, 1200), NetTotals(400, 80)),
            (400, 80),
        )


class ObserverLiveSmokeTest(unittest.TestCase):
    def test_observe_current_process_writes_valid_csv(self) -> None:
        buffer = io.StringIO()
        count = observe_process(
            pid=os.getpid(),
            node_id="test-node",
            interval_s=0.05,
            duration_s=0.14,
            server_port=50051,
            output=buffer,
        )

        self.assertGreaterEqual(count, 2)
        rows = list(csv.reader(io.StringIO(buffer.getvalue())))
        self.assertEqual(tuple(rows[0]), CSV_COLUMNS)
        self.assertEqual(len(rows) - 1, count)

        for row in rows[1:]:
            self.assertEqual(row[2], "test-node")
            self.assertEqual(int(row[3]), os.getpid())
            self.assertGreaterEqual(float(row[4]), 0.0)
            self.assertGreater(int(row[5]), 0)
            self.assertGreater(float(row[6]), 0.0)


if __name__ == "__main__":
    unittest.main()
