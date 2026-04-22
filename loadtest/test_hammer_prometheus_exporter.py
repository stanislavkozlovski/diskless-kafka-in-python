from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from loadtest.hammer_prometheus_exporter import render_prometheus


class HammerPrometheusExporterTest(unittest.TestCase):
    def test_render_prometheus_exposes_producer_and_consumer_latency_metrics(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = Path(tmpdir)
            (run_dir / "client-30s.jsonl").write_text(
                json.dumps(
                    {
                        "scenario_name": "single-broker-32mib",
                        "phase": "steady",
                        "collected_at_ms": 1_000,
                        "interval_seconds": 30.0,
                        "rates": {"successful_mib_per_sec": 31.95},
                        "latency_ms": {"p50": 565.0, "p95": 1282.0, "p99": 1622.0},
                        "inflight_requests": {"current": 8, "peak": 512},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            (run_dir / "consume-client-30s.jsonl").write_text(
                json.dumps(
                    {
                        "scenario_name": "single-broker-32mib",
                        "phase": "steady",
                        "collected_at_ms": 2_000,
                        "interval_seconds": 30.0,
                        "rates": {"successful_mib_per_sec": 30.30},
                        "latency_ms": {"p50": 72.5, "p95": 847.5, "p99": 1080.3},
                        "inflight_requests": {"current": 3, "peak": 15},
                        "counts": {"empty_response_count": 0},
                    }
                )
                + "\n",
                encoding="utf-8",
            )

            with mock.patch("loadtest.hammer_prometheus_exporter.time.time", return_value=3.0):
                rendered = render_prometheus(run_dir).decode("utf-8")

        self.assertIn('leaderless_log_hammer_snapshot_present{hammer="producer"} 1', rendered)
        self.assertIn(
            'leaderless_log_hammer_successful_mib_per_sec{hammer="producer",scenario_name="single-broker-32mib"} 31.949999999999999',
            rendered,
        )
        self.assertIn(
            'leaderless_log_hammer_latency_ms{hammer="producer",quantile="p95",scenario_name="single-broker-32mib"} 1282',
            rendered,
        )
        self.assertIn(
            'leaderless_log_hammer_latency_ms{hammer="consumer",quantile="p99",scenario_name="single-broker-32mib"} 1080.3',
            rendered,
        )
        self.assertIn(
            'leaderless_log_hammer_inflight_requests{hammer="consumer",kind="peak",scenario_name="single-broker-32mib"} 15',
            rendered,
        )
        self.assertIn(
            'leaderless_log_hammer_empty_response_count{hammer="consumer",scenario_name="single-broker-32mib"} 0',
            rendered,
        )

    def test_render_prometheus_marks_missing_snapshots_absent(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            rendered = render_prometheus(tmpdir).decode("utf-8")

        self.assertIn('leaderless_log_hammer_snapshot_present{hammer="producer"} 0', rendered)
        self.assertIn('leaderless_log_hammer_snapshot_present{hammer="consumer"} 0', rendered)


if __name__ == "__main__":
    unittest.main()
