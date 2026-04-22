from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from loadtest.precreate import PARTITION_MANIFEST_FILENAME, precreate_partitions
from loadtest.scenario import LoadTestScenario


class PartitionNotInitialized(Exception):
    pass


def _scenario_config(**overrides: object) -> dict[str, object]:
    config: dict[str, object] = {
        "scenario_name": "precreate-dev",
        "duration_seconds": 60,
        "broker_count": 2,
        "http_clients_per_broker": 4,
        "target_mib_per_sec_per_broker": 8,
        "record_size_bytes": 256,
        "topic_partitions_per_request": 2,
        "records_per_topic_partition_per_request": 8,
        "topic_count": 2,
        "partitions_per_topic": 2,
        "request_distribution": "uniform_spread",
        "owner_set_size": 2,
        "routing_policy": "round_robin",
        "load_shape_seed": 11,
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


class _FakePartitionWriter:
    def __init__(self) -> None:
        self.initialized: set[tuple[str, int]] = set()
        self.initialize_calls: list[tuple[str, int]] = []
        self.closed = False

    def get_partition_status(self, topic: str, partition: int) -> dict[str, object]:
        if (topic, partition) not in self.initialized:
            raise PartitionNotInitialized(f"{topic}[{partition}] not initialized")
        return {"topic": topic, "partition": partition}

    def initialize_partition(self, topic: str, partition: int) -> None:
        self.initialize_calls.append((topic, partition))
        self.initialized.add((topic, partition))

    def close(self) -> None:
        self.closed = True


class PrecreatePartitionsTest(unittest.TestCase):
    def test_precreate_writes_manifest_with_created_counts(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())
        writer = _FakePartitionWriter()

        with tempfile.TemporaryDirectory() as tmpdir:
            manifest = precreate_partitions(
                scenario,
                writer=writer,
                run_dir=tmpdir,
            )
            manifest_path = Path(tmpdir) / PARTITION_MANIFEST_FILENAME
            payload = json.loads(manifest_path.read_text(encoding="utf-8"))

        self.assertEqual(4, manifest.counts["attempted"])
        self.assertEqual(4, manifest.counts["created"])
        self.assertEqual(0, manifest.counts["already_existing"])
        self.assertEqual(4, len(writer.initialize_calls))
        self.assertEqual(2, len(payload["topic_layout"]))
        self.assertEqual("precreate-dev-topic-0000", payload["topic_layout"][0]["topic"])
        self.assertEqual("created", payload["partitions"][0]["status"])

    def test_precreate_is_idempotent_on_second_run(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())
        writer = _FakePartitionWriter()

        with tempfile.TemporaryDirectory() as tmpdir:
            first = precreate_partitions(
                scenario,
                writer=writer,
                run_dir=tmpdir,
            )
            second = precreate_partitions(
                scenario,
                writer=writer,
                run_dir=tmpdir,
            )

        self.assertEqual(4, first.counts["created"])
        self.assertEqual(0, first.counts["already_existing"])
        self.assertEqual(0, second.counts["created"])
        self.assertEqual(4, second.counts["already_existing"])
        self.assertEqual(4, len(writer.initialize_calls))

    def test_precreate_uses_even_partition_distribution_without_partitions_per_topic(self) -> None:
        config = _scenario_config(topic_count=3, total_partition_count=5)
        del config["partitions_per_topic"]
        scenario = LoadTestScenario.from_dict(config)
        writer = _FakePartitionWriter()

        with tempfile.TemporaryDirectory() as tmpdir:
            manifest = precreate_partitions(
                scenario,
                writer=writer,
                run_dir=tmpdir,
            )

        self.assertEqual(
            [
                {"topic": "precreate-dev-topic-0000", "partition_count": 2},
                {"topic": "precreate-dev-topic-0001", "partition_count": 2},
                {"topic": "precreate-dev-topic-0002", "partition_count": 1},
            ],
            manifest.topic_layout,
        )
        self.assertEqual(5, manifest.counts["attempted"])


if __name__ == "__main__":
    unittest.main()
