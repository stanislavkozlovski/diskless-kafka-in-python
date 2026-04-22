from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from loadtest.routing import (
    BrokerRouter,
    ROUTING_MANIFEST_FILENAME,
    RoutingManifest,
    RoutingManifestEntry,
    TopicPartition,
    build_routing_manifest,
)
from loadtest.scenario import (
    LoadTestScenario,
    RequestGroupingPolicy,
    RoutingPolicy,
)


def _scenario_config(**overrides: object) -> dict[str, object]:
    config: dict[str, object] = {
        "scenario_name": "routing-dev",
        "duration_seconds": 60,
        "broker_count": 4,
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


class RoutingManifestTest(unittest.TestCase):
    def test_build_routing_manifest_is_deterministic_and_round_trips(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())
        broker_ids = ("broker-000", "broker-001", "broker-002", "broker-003")

        manifest = build_routing_manifest(scenario, broker_ids)
        rebuilt = build_routing_manifest(scenario, broker_ids)

        self.assertEqual(manifest, rebuilt)
        self.assertEqual(4, len(manifest.partitions))

        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / ROUTING_MANIFEST_FILENAME
            manifest.write_json(path)
            reloaded = RoutingManifest.from_path(path)

        self.assertEqual(manifest, reloaded)

    def test_unrestricted_fanout_assigns_all_brokers(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(
                owner_set_size=4,
                routing_policy=RoutingPolicy.UNRESTRICTED_FANOUT.value,
            )
        )
        broker_ids = ("broker-000", "broker-001", "broker-002", "broker-003")

        manifest = build_routing_manifest(scenario, broker_ids)

        self.assertEqual(4, manifest.owner_set_size)
        for entry in manifest.partitions:
            self.assertEqual(set(broker_ids), set(entry.owner_set))


class BrokerRouterTest(unittest.TestCase):
    def test_round_robin_cycles_within_owner_set(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())
        router = BrokerRouter.from_scenario(
            scenario,
            ("broker-000", "broker-001", "broker-002", "broker-003"),
        )
        topic_partition = TopicPartition("routing-dev-topic-0000", 0)
        owner_set = router.owner_set_for(topic_partition.topic, topic_partition.partition)

        first = router.route_topic_partitions((topic_partition,))
        second = router.route_topic_partitions((topic_partition,))
        third = router.route_topic_partitions((topic_partition,))

        self.assertEqual(owner_set[0], first.groups[0].broker_id)
        self.assertEqual(owner_set[1], second.groups[0].broker_id)
        self.assertEqual(owner_set[0], third.groups[0].broker_id)

    def test_least_inflight_prefers_less_busy_live_owner(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(
                routing_policy=RoutingPolicy.LEAST_INFLIGHT.value,
                owner_set_size=3,
            )
        )
        router = BrokerRouter.from_scenario(
            scenario,
            ("broker-000", "broker-001", "broker-002", "broker-003"),
        )
        topic_partition = TopicPartition("routing-dev-topic-0000", 0)
        owner_set = router.owner_set_for(topic_partition.topic, topic_partition.partition)

        router.mark_request_started(owner_set[0])
        router.mark_request_started(owner_set[0])

        plan = router.route_topic_partitions((topic_partition,))

        self.assertEqual(owner_set[1], plan.groups[0].broker_id)

    def test_failed_owner_remaps_only_within_owner_set(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config(owner_set_size=3))
        router = BrokerRouter.from_scenario(
            scenario,
            ("broker-000", "broker-001", "broker-002", "broker-003"),
        )
        topic_partition = TopicPartition("routing-dev-topic-0000", 0)
        owner_set = router.owner_set_for(topic_partition.topic, topic_partition.partition)

        first = router.route_topic_partitions((topic_partition,))
        failed_broker = first.groups[0].broker_id
        live_brokers = [broker_id for broker_id in owner_set if broker_id != failed_broker]

        remapped = router.route_topic_partitions(
            (topic_partition,),
            live_broker_ids=live_brokers,
        )

        self.assertEqual(1, len(remapped.remap_events))
        event = remapped.remap_events[0]
        self.assertEqual("previous_broker_unavailable", event.reason)
        self.assertEqual(failed_broker, event.previous_broker_id)
        self.assertIn(remapped.groups[0].broker_id, owner_set)
        self.assertNotEqual(failed_broker, remapped.groups[0].broker_id)

    def test_single_owner_partition_becomes_unroutable_when_owner_is_down(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(
                broker_count=2,
                owner_set_size=1,
                oxia_dataserver_count=2,
                oxia_replication_factor=2,
            )
        )
        router = BrokerRouter.from_scenario(
            scenario,
            ("broker-000", "broker-001"),
        )
        topic_partition = TopicPartition("routing-dev-topic-0000", 0)
        owner_set = router.owner_set_for(topic_partition.topic, topic_partition.partition)

        router.route_topic_partitions((topic_partition,))
        failed_owner = owner_set[0]
        unroutable = router.route_topic_partitions(
            (topic_partition,),
            live_broker_ids=[broker_id for broker_id in ("broker-000", "broker-001") if broker_id != failed_owner],
        )

        self.assertEqual(0, len(unroutable.groups))
        self.assertEqual((topic_partition,), unroutable.unroutable_partitions)
        self.assertEqual("owner_set_unavailable", unroutable.remap_events[0].reason)

    def test_owner_set_intersection_groups_only_compatible_partitions(self) -> None:
        manifest = RoutingManifest(
            scenario_name="routing-dev",
            load_shape_seed=11,
            owner_set_size=2,
            routing_policy=RoutingPolicy.ROUND_ROBIN.value,
            request_grouping_policy=RequestGroupingPolicy.OWNER_SET_INTERSECTION.value,
            brokers=("broker-a", "broker-b", "broker-c"),
            partitions=(
                RoutingManifestEntry(
                    topic="orders",
                    partition=0,
                    owner_set=("broker-a", "broker-b"),
                ),
                RoutingManifestEntry(
                    topic="orders",
                    partition=1,
                    owner_set=("broker-b", "broker-c"),
                ),
                RoutingManifestEntry(
                    topic="orders",
                    partition=2,
                    owner_set=("broker-c",),
                ),
            ),
        )
        router = BrokerRouter(
            manifest,
            routing_policy=RoutingPolicy.ROUND_ROBIN,
            request_grouping_policy=RequestGroupingPolicy.OWNER_SET_INTERSECTION,
        )

        plan = router.route_topic_partitions(
            (
                TopicPartition("orders", 0),
                TopicPartition("orders", 1),
                TopicPartition("orders", 2),
            )
        )

        self.assertEqual(2, len(plan.groups))
        self.assertEqual("broker-b", plan.groups[0].broker_id)
        self.assertEqual(
            (
                TopicPartition("orders", 0),
                TopicPartition("orders", 1),
            ),
            plan.groups[0].topic_partitions,
        )
        self.assertEqual(("broker-b",), plan.groups[0].candidate_brokers)
        self.assertEqual(("broker-c",), plan.groups[1].candidate_brokers)


if __name__ == "__main__":
    unittest.main()
