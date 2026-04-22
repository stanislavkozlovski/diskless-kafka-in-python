from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from loadtest.scenario import (
    BrokerLocalityMode,
    LoadTestScenario,
    OxiaMode,
    RequestDistribution,
    RequestGroupingPolicy,
    RoutingPolicy,
    ScenarioValidationError,
)


def _base_config(**overrides: object) -> dict[str, object]:
    config: dict[str, object] = {
        "scenario_name": "single-broker-32mib",
        "duration_seconds": 300,
        "broker_count": 4,
        "http_clients_per_broker": 10,
        "target_mib_per_sec_per_broker": 32,
        "record_size_bytes": 1024,
        "topic_partitions_per_request": 4,
        "records_per_topic_partition_per_request": 10,
        "topic_count": 2,
        "partitions_per_topic": 16,
        "request_distribution": "uniform_spread",
        "owner_set_size": 3,
        "routing_policy": "round_robin",
        "load_shape_seed": 7,
        "oxia_mode": "clustered",
        "oxia_dataserver_count": 3,
        "oxia_replication_factor": 3,
        "oxia_initial_shard_count": 2,
        "minio_bucket": "leaderless-log-wal",
        "batch_max_bytes": 1_048_576,
        "batch_max_delay_ms": 25,
        "batch_max_buffer_bytes": 8_388_608,
    }
    config.update(overrides)
    return config


class LoadTestScenarioTest(unittest.TestCase):
    def test_from_dict_applies_defaults_and_round_trips(self) -> None:
        scenario = LoadTestScenario.from_dict(_base_config())

        self.assertEqual(scenario.warmup_seconds, 0)
        self.assertEqual(scenario.cooldown_seconds, 0)
        self.assertEqual(scenario.request_timeout_ms, 30_000)
        self.assertEqual(
            scenario.request_grouping_policy,
            RequestGroupingPolicy.SINGLE_SELECTED_BROKER,
        )
        self.assertTrue(scenario.precreate_partitions)
        self.assertFalse(scenario.keep_stack_running)
        self.assertFalse(scenario.consumer_enabled)
        self.assertEqual(0, scenario.consumer_count)
        self.assertEqual(0, scenario.consume_http_clients_per_broker)
        self.assertEqual(0.0, scenario.consume_target_mib_per_sec_per_broker)
        self.assertEqual(250, scenario.consume_max_wait_ms)
        self.assertEqual(1024 * 1024, scenario.consume_partition_max_bytes)
        self.assertFalse(scenario.compactor_enabled)
        self.assertEqual(0, scenario.compactor_count)
        self.assertEqual(1, scenario.compactor_workers)
        self.assertEqual(BrokerLocalityMode.SHARED, scenario.broker_locality_mode)
        self.assertEqual(scenario.total_partition_count, 32)
        self.assertEqual(scenario.total_http_clients, 40)
        self.assertEqual(scenario.records_per_request, 40)

        resolved = scenario.to_dict()
        self.assertEqual(resolved["request_distribution"], "uniform_spread")
        self.assertEqual(resolved["routing_policy"], "round_robin")
        self.assertEqual(resolved["oxia_mode"], "clustered")
        self.assertFalse(resolved["consumer_enabled"])
        self.assertEqual(0, resolved["consumer_count"])
        self.assertEqual(0, resolved["consume_http_clients_per_broker"])
        self.assertEqual(0.0, resolved["consume_target_mib_per_sec_per_broker"])
        self.assertEqual(250, resolved["consume_max_wait_ms"])
        self.assertEqual(1024 * 1024, resolved["consume_partition_max_bytes"])
        self.assertFalse(resolved["compactor_enabled"])
        self.assertEqual(0, resolved["compactor_count"])
        self.assertEqual(1, resolved["compactor_workers"])
        self.assertEqual("shared", resolved["broker_locality_mode"])

        round_tripped = LoadTestScenario.from_dict(resolved)
        self.assertEqual(round_tripped, scenario)

    def test_from_dict_accepts_total_partition_count_without_partitions_per_topic(self) -> None:
        config = _base_config(topic_count=3, total_partition_count=17)
        del config["partitions_per_topic"]

        scenario = LoadTestScenario.from_dict(config)

        self.assertEqual(scenario.partitions_per_topic, None)
        self.assertEqual(scenario.total_partition_count, 17)

    def test_from_dict_allows_missing_minio_bucket(self) -> None:
        config = _base_config()
        del config["minio_bucket"]

        scenario = LoadTestScenario.from_dict(config)

        self.assertIsNone(scenario.minio_bucket)

    def test_from_dict_accepts_compactor_enabled(self) -> None:
        scenario = LoadTestScenario.from_dict(_base_config(compactor_enabled=True))

        self.assertTrue(scenario.compactor_enabled)
        self.assertEqual(1, scenario.compactor_count)

    def test_from_dict_accepts_consumer_enabled(self) -> None:
        scenario = LoadTestScenario.from_dict(_base_config(consumer_enabled=True))

        self.assertTrue(scenario.consumer_enabled)
        self.assertEqual(1, scenario.consumer_count)

    def test_from_dict_accepts_explicit_consumer_topology(self) -> None:
        scenario = LoadTestScenario.from_dict(_base_config(consumer_count=2))

        self.assertTrue(scenario.consumer_enabled)
        self.assertEqual(2, scenario.consumer_count)

    def test_from_dict_enables_consumer_topology_for_consume_hammer(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _base_config(consume_target_mib_per_sec_per_broker=32.0)
        )

        self.assertTrue(scenario.consumer_enabled)
        self.assertEqual(1, scenario.consumer_count)
        self.assertEqual(10, scenario.consume_http_clients_per_broker)
        self.assertEqual(32.0, scenario.consume_target_mib_per_sec_per_broker)

    def test_from_dict_allows_broker_targets_for_consume_hammer(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _base_config(
                consumer_enabled=False,
                consumer_count=0,
                consume_target_mib_per_sec_per_broker=32.0,
            )
        )

        self.assertFalse(scenario.consumer_enabled)
        self.assertEqual(0, scenario.consumer_count)
        self.assertEqual(10, scenario.consume_http_clients_per_broker)

    def test_from_dict_accepts_explicit_compactor_topology(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _base_config(
                compactor_count=2,
                compactor_workers=2,
            )
        )

        self.assertTrue(scenario.compactor_enabled)
        self.assertEqual(2, scenario.compactor_count)
        self.assertEqual(2, scenario.compactor_workers)

    def test_from_dict_accepts_paired_broker_locality(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _base_config(
                broker_count=3,
                owner_set_size=1,
                consumer_enabled=True,
                consumer_count=3,
                broker_locality_mode="paired_broker",
            )
        )

        self.assertEqual(BrokerLocalityMode.PAIRED_BROKER, scenario.broker_locality_mode)

    def test_from_path_and_write_json_round_trip(self) -> None:
        scenario = LoadTestScenario.from_dict(_base_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "resolved-config.json"
            scenario.write_json(output_path)

            reloaded = LoadTestScenario.from_path(output_path)

        self.assertEqual(reloaded, scenario)

    def test_topic_partition_layout_uses_deterministic_names(self) -> None:
        scenario = LoadTestScenario.from_dict(_base_config())

        self.assertEqual("single-broker-32mib-topic-0000", scenario.topic_name(0))
        self.assertEqual("single-broker-32mib-topic-0001", scenario.topic_name(1))
        self.assertEqual(16, scenario.partition_count_for_topic(0))
        self.assertEqual(16, scenario.partition_count_for_topic(1))
        self.assertEqual(
            [
                ("single-broker-32mib-topic-0000", 0),
                ("single-broker-32mib-topic-0000", 1),
                ("single-broker-32mib-topic-0000", 2),
            ],
            scenario.iter_topic_partition_names()[:3],
        )
        self.assertEqual(32, len(scenario.iter_topic_partition_names()))

    def test_topic_partition_layout_evenly_spreads_total_partition_count(self) -> None:
        config = _base_config(topic_count=3, total_partition_count=17)
        del config["partitions_per_topic"]

        scenario = LoadTestScenario.from_dict(config)

        self.assertEqual(6, scenario.partition_count_for_topic(0))
        self.assertEqual(6, scenario.partition_count_for_topic(1))
        self.assertEqual(5, scenario.partition_count_for_topic(2))
        self.assertEqual(17, len(scenario.iter_topic_partition_names()))

    def test_rejects_unexpected_field(self) -> None:
        with self.assertRaisesRegex(
            ScenarioValidationError,
            "unexpected scenario fields: unexpected_field",
        ):
            LoadTestScenario.from_dict(
                _base_config(unexpected_field="nope")
            )

    def test_rejects_missing_required_field(self) -> None:
        config = _base_config()
        del config["routing_policy"]

        with self.assertRaisesRegex(
            ScenarioValidationError,
            "missing required scenario fields: routing_policy",
        ):
            LoadTestScenario.from_dict(config)

    def test_rejects_owner_set_size_above_broker_count(self) -> None:
        with self.assertRaisesRegex(
            ScenarioValidationError,
            "owner_set_size must be <= broker_count",
        ):
            LoadTestScenario.from_dict(_base_config(owner_set_size=5))

    def test_rejects_single_hot_partition_with_multi_partition_requests(self) -> None:
        with self.assertRaisesRegex(
            ScenarioValidationError,
            "single_hot_partition requires topic_partitions_per_request = 1",
        ):
            LoadTestScenario.from_dict(
                _base_config(
                    request_distribution=RequestDistribution.SINGLE_HOT_PARTITION.value,
                    topic_partitions_per_request=2,
                )
            )

    def test_rejects_unrestricted_fanout_without_all_brokers_owner_set(self) -> None:
        with self.assertRaisesRegex(
            ScenarioValidationError,
            "unrestricted_fanout requires owner_set_size = broker_count",
        ):
            LoadTestScenario.from_dict(
                _base_config(routing_policy=RoutingPolicy.UNRESTRICTED_FANOUT.value)
            )

    def test_rejects_paired_broker_locality_without_matching_consumer_count(self) -> None:
        with self.assertRaisesRegex(
            ScenarioValidationError,
            "paired_broker locality requires consumer_count = broker_count",
        ):
            LoadTestScenario.from_dict(
                _base_config(
                    broker_count=3,
                    owner_set_size=1,
                    consumer_enabled=True,
                    consumer_count=2,
                    broker_locality_mode="paired_broker",
                )
            )

    def test_rejects_paired_broker_locality_without_single_owner_set(self) -> None:
        with self.assertRaisesRegex(
            ScenarioValidationError,
            "paired_broker locality requires owner_set_size = 1",
        ):
            LoadTestScenario.from_dict(
                _base_config(
                    broker_count=3,
                    owner_set_size=2,
                    consumer_enabled=True,
                    consumer_count=3,
                    broker_locality_mode="paired_broker",
                )
            )

    def test_rejects_batch_buffer_smaller_than_batch_max(self) -> None:
        with self.assertRaisesRegex(
            ScenarioValidationError,
            "batch_max_buffer_bytes must be >= batch_max_bytes",
        ):
            LoadTestScenario.from_dict(
                _base_config(batch_max_buffer_bytes=1024)
            )

    def test_rejects_inconsistent_partition_layout(self) -> None:
        with self.assertRaisesRegex(
            ScenarioValidationError,
            "total_partition_count must equal topic_count \\* partitions_per_topic",
        ):
            LoadTestScenario.from_dict(
                _base_config(total_partition_count=99)
            )

    def test_rejects_standalone_oxia_with_invalid_topology(self) -> None:
        with self.assertRaisesRegex(
            ScenarioValidationError,
            "standalone Oxia requires oxia_replication_factor = 1",
        ):
            LoadTestScenario.from_dict(
                _base_config(
                    oxia_mode=OxiaMode.STANDALONE.value,
                    oxia_dataserver_count=1,
                    oxia_replication_factor=2,
                    owner_set_size=1,
                    broker_count=1,
                )
            )


if __name__ == "__main__":
    unittest.main()
