from __future__ import annotations

import unittest

from loadtest.s3_put_probe import _summarize_latencies


class S3PutProbeTest(unittest.TestCase):
    def test_summarize_latencies_handles_empty(self) -> None:
        self.assertEqual(
            {
                "count": 0,
                "min": None,
                "mean": None,
                "p50": None,
                "p95": None,
                "p99": None,
                "max": None,
            },
            _summarize_latencies([]),
        )

    def test_summarize_latencies_reports_percentiles(self) -> None:
        summary = _summarize_latencies([0.1, 0.2, 0.3, 0.4, 0.5])

        self.assertEqual(5, summary["count"])
        self.assertAlmostEqual(0.1, summary["min"])
        self.assertAlmostEqual(0.3, summary["mean"])
        self.assertAlmostEqual(0.3, summary["p50"])
        self.assertAlmostEqual(0.48, summary["p95"])
        self.assertAlmostEqual(0.496, summary["p99"])
        self.assertAlmostEqual(0.5, summary["max"])
