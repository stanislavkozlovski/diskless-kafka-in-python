from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from loadtest.kernel_sampler import read_kernel_tcp_counters


class KernelSamplerTest(unittest.TestCase):
    def test_read_kernel_tcp_counters_parses_netstat_and_snmp(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            netstat_path = tmp_path / "netstat"
            snmp_path = tmp_path / "snmp"
            netstat_path.write_text(
                "TcpExt: ListenOverflows ListenDrops TCPBacklogDrop\n"
                "TcpExt: 7 11 13\n",
                encoding="utf-8",
            )
            snmp_path.write_text(
                "Tcp: ActiveOpens PassiveOpens AttemptFails OutRsts\n"
                "Tcp: 1 2 3 4\n",
                encoding="utf-8",
            )

            counters = read_kernel_tcp_counters(
                netstat_path=netstat_path,
                snmp_path=snmp_path,
            )

            self.assertEqual(7, counters["TcpExt"]["ListenOverflows"])
            self.assertEqual(11, counters["TcpExt"]["ListenDrops"])
            self.assertEqual(13, counters["TcpExt"]["TCPBacklogDrop"])
            self.assertEqual(1, counters["Tcp"]["ActiveOpens"])
            self.assertEqual(2, counters["Tcp"]["PassiveOpens"])
            self.assertEqual(4, counters["Tcp"]["OutRsts"])


if __name__ == "__main__":
    unittest.main()
