from __future__ import annotations

from pathlib import Path
import tempfile
import unittest
from unittest import mock

from loadtest.io_sampler import build_sample, read_process_io


class IoSamplerTest(unittest.TestCase):
    def test_read_process_io_parses_expected_fields(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            proc_io_path = Path(tmpdir) / "io"
            proc_io_path.write_text(
                "rchar: 1\n"
                "wchar: 2\n"
                "syscr: 3\n"
                "syscw: 4\n"
                "read_bytes: 5\n"
                "write_bytes: 6\n"
                "cancelled_write_bytes: 7\n",
                encoding="utf-8",
            )

            with mock.patch("loadtest.io_sampler.Path.exists", return_value=True), mock.patch(
                "loadtest.io_sampler.Path.read_text",
                return_value=proc_io_path.read_text(encoding="utf-8"),
            ):
                payload = read_process_io(1234)

        self.assertEqual(
            {
                "rchar": 1,
                "wchar": 2,
                "syscr": 3,
                "syscw": 4,
                "read_bytes": 5,
                "write_bytes": 6,
                "cancelled_write_bytes": 7,
            },
            payload,
        )

    def test_build_sample_reports_path_and_process_rates(self) -> None:
        previous = {
            "sampled_at_ms": 1000,
            "process_io": {
                "read_bytes": 50,
                "write_bytes": 100,
                "cancelled_write_bytes": 25,
            },
        }
        fake_stat = mock.Mock(
            f_blocks=100,
            f_frsize=4096,
            f_bavail=40,
            f_bfree=50,
        )
        with mock.patch("loadtest.io_sampler.os.statvfs", return_value=fake_stat), mock.patch(
            "loadtest.io_sampler.read_process_io",
            return_value={
                "read_bytes": 150,
                "write_bytes": 300,
                "cancelled_write_bytes": 35,
            },
        ):
            sample = build_sample(
                path=Path("/tmp/minio-data"),
                pid=4321,
                previous_sample=previous,
                sampled_at_ms=3000,
            )

        self.assertEqual("/tmp/minio-data", sample["path"])
        self.assertEqual(409600, sample["path_total_bytes"])
        self.assertEqual(163840, sample["path_available_bytes"])
        self.assertEqual(204800, sample["path_used_bytes"])
        self.assertEqual(2.0, sample["interval_seconds"])
        self.assertEqual(50.0, sample["process_read_bytes_per_sec"])
        self.assertEqual(100.0, sample["process_write_bytes_per_sec"])
        self.assertEqual(5.0, sample["process_cancelled_write_bytes_per_sec"])


if __name__ == "__main__":
    unittest.main()
