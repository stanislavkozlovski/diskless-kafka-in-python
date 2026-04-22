from __future__ import annotations

from pathlib import Path
import unittest

from loadtest.scenario import LoadTestScenario


class RunConfigsTest(unittest.TestCase):
    def test_all_committed_run_configs_parse(self) -> None:
        config_dir = Path(__file__).resolve().parent / "run-configs"
        config_paths = sorted(config_dir.glob("*.json"))

        self.assertEqual(
            [
                "clustered-2b-2c-10m.json",
                "density-16-brokers-512mib.json",
                "fanout-negative-control.json",
                "investigate-3b-100mib-produce-only-short.json",
                "public-s3-demo-5m-scaleout.json",
                "public-s3-demo-5m.json",
                "sanity-clustered.json",
                "scaleout-3b-3c-3comp-100mib-locality.json",
                "scaleout-4-brokers-128mib.json",
                "single-broker-32mib.json",
                "standalone-control.json",
            ],
            [path.name for path in config_paths],
        )

        scenarios = [LoadTestScenario.from_path(path) for path in config_paths]

        self.assertEqual(
            [path.stem for path in config_paths],
            [scenario.scenario_name for scenario in scenarios],
        )
        self.assertTrue(any(scenario.oxia_mode.value == "standalone" for scenario in scenarios))
        self.assertTrue(any(scenario.compactor_count > 0 for scenario in scenarios))
        self.assertTrue(
            any(scenario.routing_policy.value == "unrestricted_fanout" for scenario in scenarios)
        )
        for scenario in scenarios:
            self.assertLessEqual(
                scenario.total_partition_count,
                scenario.broker_count * 32,
                (
                    f"{scenario.scenario_name} exceeds the rough committed limit of "
                    "32 total topic-partitions per broker"
                ),
            )


if __name__ == "__main__":
    unittest.main()
