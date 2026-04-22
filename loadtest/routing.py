from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path

from loadtest.scenario import (
    LoadTestScenario,
    RequestGroupingPolicy,
    RoutingPolicy,
)

ROUTING_MANIFEST_FILENAME = "routing-manifest.json"


@dataclass(frozen=True, slots=True)
class TopicPartition:
    topic: str
    partition: int

    def key(self) -> str:
        return f"{self.topic}:{self.partition}"

    def to_dict(self) -> dict[str, object]:
        return {
            "topic": self.topic,
            "partition": self.partition,
        }


@dataclass(frozen=True, slots=True)
class RoutingManifestEntry:
    topic: str
    partition: int
    owner_set: tuple[str, ...]

    @property
    def topic_partition(self) -> TopicPartition:
        return TopicPartition(topic=self.topic, partition=self.partition)

    def to_dict(self) -> dict[str, object]:
        return {
            "topic": self.topic,
            "partition": self.partition,
            "owner_set": list(self.owner_set),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "RoutingManifestEntry":
        owner_set = payload.get("owner_set")
        if not isinstance(owner_set, list) or not all(isinstance(item, str) for item in owner_set):
            raise ValueError("routing manifest entry owner_set must be a list of strings")
        topic = payload.get("topic")
        partition = payload.get("partition")
        if not isinstance(topic, str) or not topic:
            raise ValueError("routing manifest entry topic must be a non-empty string")
        if isinstance(partition, bool) or not isinstance(partition, int) or partition < 0:
            raise ValueError("routing manifest entry partition must be a non-negative integer")
        return cls(
            topic=topic,
            partition=partition,
            owner_set=tuple(owner_set),
        )


@dataclass(frozen=True, slots=True)
class RoutingManifest:
    scenario_name: str
    load_shape_seed: int
    owner_set_size: int
    routing_policy: str
    request_grouping_policy: str
    brokers: tuple[str, ...]
    partitions: tuple[RoutingManifestEntry, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "scenario_name": self.scenario_name,
            "load_shape_seed": self.load_shape_seed,
            "owner_set_size": self.owner_set_size,
            "routing_policy": self.routing_policy,
            "request_grouping_policy": self.request_grouping_policy,
            "brokers": list(self.brokers),
            "partitions": [entry.to_dict() for entry in self.partitions],
        }

    def write_json(self, path: str | Path) -> None:
        output_path = Path(path)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(
            json.dumps(self.to_dict(), indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "RoutingManifest":
        brokers = payload.get("brokers")
        if not isinstance(brokers, list) or not all(isinstance(item, str) for item in brokers):
            raise ValueError("routing manifest brokers must be a list of strings")
        partitions_payload = payload.get("partitions")
        if not isinstance(partitions_payload, list):
            raise ValueError("routing manifest partitions must be a list")
        scenario_name = payload.get("scenario_name")
        load_shape_seed = payload.get("load_shape_seed")
        owner_set_size = payload.get("owner_set_size")
        routing_policy = payload.get("routing_policy")
        request_grouping_policy = payload.get("request_grouping_policy")
        if not isinstance(scenario_name, str) or not scenario_name:
            raise ValueError("routing manifest scenario_name must be a non-empty string")
        if isinstance(load_shape_seed, bool) or not isinstance(load_shape_seed, int) or load_shape_seed < 0:
            raise ValueError("routing manifest load_shape_seed must be a non-negative integer")
        if isinstance(owner_set_size, bool) or not isinstance(owner_set_size, int) or owner_set_size < 1:
            raise ValueError("routing manifest owner_set_size must be >= 1")
        if not isinstance(routing_policy, str) or not routing_policy:
            raise ValueError("routing manifest routing_policy must be a non-empty string")
        if not isinstance(request_grouping_policy, str) or not request_grouping_policy:
            raise ValueError(
                "routing manifest request_grouping_policy must be a non-empty string"
            )
        return cls(
            scenario_name=scenario_name,
            load_shape_seed=load_shape_seed,
            owner_set_size=owner_set_size,
            routing_policy=routing_policy,
            request_grouping_policy=request_grouping_policy,
            brokers=tuple(brokers),
            partitions=tuple(
                RoutingManifestEntry.from_dict(entry)
                for entry in partitions_payload
            ),
        )

    @classmethod
    def from_path(cls, path: str | Path) -> "RoutingManifest":
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("routing manifest must be a JSON object")
        return cls.from_dict(payload)


@dataclass(frozen=True, slots=True)
class RoutedRequestGroup:
    broker_id: str
    topic_partitions: tuple[TopicPartition, ...]
    candidate_brokers: tuple[str, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "broker_id": self.broker_id,
            "candidate_brokers": list(self.candidate_brokers),
            "topic_partitions": [item.to_dict() for item in self.topic_partitions],
        }


@dataclass(frozen=True, slots=True)
class RoutingRemapEvent:
    topic: str
    partition: int
    previous_broker_id: str | None
    selected_broker_id: str | None
    reason: str
    owner_set: tuple[str, ...]
    live_owner_set: tuple[str, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "topic": self.topic,
            "partition": self.partition,
            "previous_broker_id": self.previous_broker_id,
            "selected_broker_id": self.selected_broker_id,
            "reason": self.reason,
            "owner_set": list(self.owner_set),
            "live_owner_set": list(self.live_owner_set),
        }


@dataclass(frozen=True, slots=True)
class RoutePlan:
    groups: tuple[RoutedRequestGroup, ...]
    remap_events: tuple[RoutingRemapEvent, ...]
    unroutable_partitions: tuple[TopicPartition, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "groups": [group.to_dict() for group in self.groups],
            "remap_events": [event.to_dict() for event in self.remap_events],
            "unroutable_partitions": [
                item.to_dict() for item in self.unroutable_partitions
            ],
        }


def build_owner_set(
    *,
    topic: str,
    partition: int,
    broker_ids: Sequence[str],
    owner_set_size: int,
    load_shape_seed: int,
) -> tuple[str, ...]:
    if owner_set_size < 1:
        raise ValueError("owner_set_size must be >= 1")
    if owner_set_size > len(broker_ids):
        raise ValueError("owner_set_size must be <= len(broker_ids)")
    ranked = sorted(
        broker_ids,
        key=lambda broker_id: (
            -_rendezvous_score(
                topic=topic,
                partition=partition,
                broker_id=broker_id,
                load_shape_seed=load_shape_seed,
            ),
            broker_id,
        ),
    )
    return tuple(ranked[:owner_set_size])


def build_routing_manifest(
    scenario: LoadTestScenario,
    broker_ids: Sequence[str],
) -> RoutingManifest:
    owner_set_size = (
        len(broker_ids)
        if scenario.routing_policy is RoutingPolicy.UNRESTRICTED_FANOUT
        else scenario.owner_set_size
    )
    return RoutingManifest(
        scenario_name=scenario.scenario_name,
        load_shape_seed=scenario.load_shape_seed,
        owner_set_size=owner_set_size,
        routing_policy=scenario.routing_policy.value,
        request_grouping_policy=scenario.request_grouping_policy.value,
        brokers=tuple(broker_ids),
        partitions=tuple(
            RoutingManifestEntry(
                topic=topic,
                partition=partition,
                owner_set=build_owner_set(
                    topic=topic,
                    partition=partition,
                    broker_ids=broker_ids,
                    owner_set_size=owner_set_size,
                    load_shape_seed=scenario.load_shape_seed,
                ),
            )
            for topic, partition in scenario.iter_topic_partition_names()
        ),
    )


class BrokerRouter:
    def __init__(
        self,
        manifest: RoutingManifest,
        *,
        routing_policy: RoutingPolicy,
        request_grouping_policy: RequestGroupingPolicy,
    ) -> None:
        self._manifest = manifest
        self._routing_policy = routing_policy
        self._request_grouping_policy = request_grouping_policy
        self._entry_by_partition = {
            entry.topic_partition: entry
            for entry in manifest.partitions
        }
        self._broker_order = {
            broker_id: index for index, broker_id in enumerate(manifest.brokers)
        }
        self._round_robin_counters: dict[str, int] = defaultdict(int)
        self._inflight_by_broker: dict[str, int] = defaultdict(int)
        self._last_selected_broker: dict[TopicPartition, str | None] = {}
        self._live_brokers: set[str] = set(manifest.brokers)

    @classmethod
    def from_scenario(
        cls,
        scenario: LoadTestScenario,
        broker_ids: Sequence[str],
    ) -> "BrokerRouter":
        manifest = build_routing_manifest(scenario, broker_ids)
        return cls(
            manifest,
            routing_policy=scenario.routing_policy,
            request_grouping_policy=scenario.request_grouping_policy,
        )

    @property
    def manifest(self) -> RoutingManifest:
        return self._manifest

    def owner_set_for(self, topic: str, partition: int) -> tuple[str, ...]:
        key = TopicPartition(topic=topic, partition=partition)
        return self._entry_for(key).owner_set

    def set_live_brokers(self, broker_ids: Iterable[str]) -> None:
        self._live_brokers = set(broker_ids)

    def mark_request_started(self, broker_id: str) -> None:
        self._inflight_by_broker[broker_id] += 1

    def mark_request_finished(self, broker_id: str) -> None:
        current = self._inflight_by_broker.get(broker_id, 0)
        if current <= 1:
            self._inflight_by_broker.pop(broker_id, None)
            return
        self._inflight_by_broker[broker_id] = current - 1

    def route_topic_partitions(
        self,
        topic_partitions: Sequence[TopicPartition],
        *,
        live_broker_ids: Iterable[str] | None = None,
    ) -> RoutePlan:
        live_set = set(self._live_brokers if live_broker_ids is None else live_broker_ids)
        if self._request_grouping_policy is RequestGroupingPolicy.OWNER_SET_INTERSECTION:
            return self._route_by_owner_set_intersection(topic_partitions, live_set=live_set)
        return self._route_by_selected_broker(topic_partitions, live_set=live_set)

    def _route_by_selected_broker(
        self,
        topic_partitions: Sequence[TopicPartition],
        *,
        live_set: set[str],
    ) -> RoutePlan:
        grouped: dict[str, list[TopicPartition]] = {}
        candidate_brokers: dict[str, tuple[str, ...]] = {}
        order: list[str] = []
        events: list[RoutingRemapEvent] = []
        unroutable: list[TopicPartition] = []

        for topic_partition in topic_partitions:
            live_candidates = self._live_owner_set(topic_partition, live_set=live_set)
            selected = self._select_broker(
                topic_partition=topic_partition,
                live_candidates=live_candidates,
            )
            event = self._record_selection(
                topic_partition=topic_partition,
                selected_broker_id=selected,
                live_owner_set=live_candidates,
            )
            if event is not None:
                events.append(event)
            if selected is None:
                unroutable.append(topic_partition)
                continue
            if selected not in grouped:
                grouped[selected] = []
                candidate_brokers[selected] = live_candidates
                order.append(selected)
            else:
                candidate_brokers[selected] = tuple(
                    broker_id
                    for broker_id in candidate_brokers[selected]
                    if broker_id in live_candidates
                )
            grouped[selected].append(topic_partition)

        return RoutePlan(
            groups=tuple(
                RoutedRequestGroup(
                    broker_id=broker_id,
                    topic_partitions=tuple(grouped[broker_id]),
                    candidate_brokers=candidate_brokers[broker_id],
                )
                for broker_id in order
            ),
            remap_events=tuple(events),
            unroutable_partitions=tuple(unroutable),
        )

    def _route_by_owner_set_intersection(
        self,
        topic_partitions: Sequence[TopicPartition],
        *,
        live_set: set[str],
    ) -> RoutePlan:
        pending = list(topic_partitions)
        groups: list[RoutedRequestGroup] = []
        events: list[RoutingRemapEvent] = []
        unroutable: list[TopicPartition] = []

        while pending:
            anchor = pending.pop(0)
            candidate_brokers = self._live_owner_set(anchor, live_set=live_set)
            if not candidate_brokers:
                event = self._record_selection(
                    topic_partition=anchor,
                    selected_broker_id=None,
                    live_owner_set=(),
                )
                if event is not None:
                    events.append(event)
                unroutable.append(anchor)
                continue

            group = [anchor]
            remaining: list[TopicPartition] = []
            for topic_partition in pending:
                live_candidates = self._live_owner_set(topic_partition, live_set=live_set)
                intersection = tuple(
                    broker_id
                    for broker_id in candidate_brokers
                    if broker_id in live_candidates
                )
                if intersection:
                    candidate_brokers = intersection
                    group.append(topic_partition)
                else:
                    remaining.append(topic_partition)
            pending = remaining

            selected = self._select_broker(
                topic_partition=anchor,
                live_candidates=candidate_brokers,
            )
            for topic_partition in group:
                event = self._record_selection(
                    topic_partition=topic_partition,
                    selected_broker_id=selected,
                    live_owner_set=candidate_brokers,
                )
                if event is not None:
                    events.append(event)
            if selected is None:
                unroutable.extend(group)
                continue
            groups.append(
                RoutedRequestGroup(
                    broker_id=selected,
                    topic_partitions=tuple(group),
                    candidate_brokers=candidate_brokers,
                )
            )

        return RoutePlan(
            groups=tuple(groups),
            remap_events=tuple(events),
            unroutable_partitions=tuple(unroutable),
        )

    def _entry_for(self, topic_partition: TopicPartition) -> RoutingManifestEntry:
        try:
            return self._entry_by_partition[topic_partition]
        except KeyError as exc:
            raise KeyError(f"unknown topic-partition: {topic_partition.key()}") from exc

    def _live_owner_set(
        self,
        topic_partition: TopicPartition,
        *,
        live_set: set[str],
    ) -> tuple[str, ...]:
        owner_set = self._entry_for(topic_partition).owner_set
        return tuple(broker_id for broker_id in owner_set if broker_id in live_set)

    def _select_broker(
        self,
        *,
        topic_partition: TopicPartition,
        live_candidates: Sequence[str],
    ) -> str | None:
        if not live_candidates:
            return None
        if self._routing_policy in (
            RoutingPolicy.ROUND_ROBIN,
            RoutingPolicy.UNRESTRICTED_FANOUT,
        ):
            token = topic_partition.key()
            counter = self._round_robin_counters[token]
            self._round_robin_counters[token] = counter + 1
            return live_candidates[counter % len(live_candidates)]
        if self._routing_policy is RoutingPolicy.LEAST_INFLIGHT:
            candidate_order = {
                broker_id: index for index, broker_id in enumerate(live_candidates)
            }
            return min(
                live_candidates,
                key=lambda broker_id: (
                    self._inflight_by_broker.get(broker_id, 0),
                    candidate_order[broker_id],
                    self._broker_order[broker_id],
                ),
            )
        raise ValueError(f"unsupported routing policy: {self._routing_policy.value}")

    def _record_selection(
        self,
        *,
        topic_partition: TopicPartition,
        selected_broker_id: str | None,
        live_owner_set: Sequence[str],
    ) -> RoutingRemapEvent | None:
        previous = self._last_selected_broker.get(topic_partition)
        self._last_selected_broker[topic_partition] = selected_broker_id
        if previous == selected_broker_id:
            return None
        if previous is None:
            return None
        if selected_broker_id is None:
            reason = "owner_set_unavailable"
        elif previous not in live_owner_set:
            reason = "previous_broker_unavailable"
        else:
            reason = "routing_policy_reselected"
        return RoutingRemapEvent(
            topic=topic_partition.topic,
            partition=topic_partition.partition,
            previous_broker_id=previous,
            selected_broker_id=selected_broker_id,
            reason=reason,
            owner_set=self._entry_for(topic_partition).owner_set,
            live_owner_set=tuple(live_owner_set),
        )


def _rendezvous_score(
    *,
    topic: str,
    partition: int,
    broker_id: str,
    load_shape_seed: int,
) -> int:
    payload = f"{load_shape_seed}\0{topic}\0{partition}\0{broker_id}".encode("utf-8")
    digest = hashlib.sha256(payload).digest()
    return int.from_bytes(digest[:8], "big", signed=False)


__all__ = [
    "BrokerRouter",
    "ROUTING_MANIFEST_FILENAME",
    "RoutePlan",
    "RoutedRequestGroup",
    "RoutingManifest",
    "RoutingManifestEntry",
    "RoutingRemapEvent",
    "TopicPartition",
    "build_owner_set",
    "build_routing_manifest",
]
