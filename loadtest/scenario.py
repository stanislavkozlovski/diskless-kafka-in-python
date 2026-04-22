from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
import json
from pathlib import Path
import re
from typing import Mapping


class ScenarioValidationError(ValueError):
    """Raised when a load-test scenario config is invalid."""


class RequestDistribution(StrEnum):
    SINGLE_HOT_PARTITION = "single_hot_partition"
    UNIFORM_SPREAD = "uniform_spread"
    ZIPF_SKEW = "zipf_skew"


class RoutingPolicy(StrEnum):
    ROUND_ROBIN = "round_robin"
    LEAST_INFLIGHT = "least_inflight"
    UNRESTRICTED_FANOUT = "unrestricted_fanout"


class RequestGroupingPolicy(StrEnum):
    SINGLE_SELECTED_BROKER = "single_selected_broker"
    OWNER_SET_INTERSECTION = "owner_set_intersection"


class BrokerLocalityMode(StrEnum):
    SHARED = "shared"
    PAIRED_BROKER = "paired_broker"


class OxiaMode(StrEnum):
    CLUSTERED = "clustered"
    STANDALONE = "standalone"


_SCENARIO_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")

_DEFAULTS: dict[str, object] = {
    "warmup_seconds": 0,
    "cooldown_seconds": 0,
    "request_timeout_ms": 30_000,
    "request_grouping_policy": RequestGroupingPolicy.SINGLE_SELECTED_BROKER.value,
    "precreate_partitions": True,
    "keep_stack_running": False,
    "writer_metadata_parallelism": 1,
    "consumer_enabled": False,
    "consumer_count": 0,
    "consume_http_clients_per_broker": 0,
    "consume_target_mib_per_sec_per_broker": 0.0,
    "consume_max_wait_ms": 250,
    "consume_partition_max_bytes": 1024 * 1024,
    "compactor_enabled": False,
    "compactor_count": 0,
    "compactor_workers": 1,
    "broker_locality_mode": BrokerLocalityMode.SHARED.value,
}

_REQUIRED_FIELDS = {
    "scenario_name",
    "duration_seconds",
    "broker_count",
    "http_clients_per_broker",
    "target_mib_per_sec_per_broker",
    "record_size_bytes",
    "topic_partitions_per_request",
    "records_per_topic_partition_per_request",
    "topic_count",
    "request_distribution",
    "owner_set_size",
    "routing_policy",
    "load_shape_seed",
    "oxia_mode",
    "oxia_dataserver_count",
    "oxia_replication_factor",
    "oxia_initial_shard_count",
    "batch_max_bytes",
    "batch_max_delay_ms",
    "batch_max_buffer_bytes",
}

_PARTITION_LAYOUT_FIELDS = {"partitions_per_topic", "total_partition_count"}

_ALLOWED_FIELDS = _REQUIRED_FIELDS | _PARTITION_LAYOUT_FIELDS | set(_DEFAULTS) | {
    "minio_bucket"
}


def _format_fields(fields: set[str]) -> str:
    return ", ".join(sorted(fields))


def _require_mapping(payload: object) -> Mapping[str, object]:
    if not isinstance(payload, Mapping):
        raise ScenarioValidationError("scenario config must be a JSON object")
    return payload


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload[key]
    if not isinstance(value, bool):
        raise ScenarioValidationError(f"{key} must be a boolean")
    return value


def _require_int(
    payload: Mapping[str, object],
    key: str,
    *,
    min_value: int | None = None,
) -> int:
    value = payload[key]
    if isinstance(value, bool) or not isinstance(value, int):
        raise ScenarioValidationError(f"{key} must be an integer")
    if min_value is not None and value < min_value:
        qualifier = f">= {min_value}"
        raise ScenarioValidationError(f"{key} must be {qualifier}")
    return value


def _require_float(
    payload: Mapping[str, object],
    key: str,
    *,
    min_value: float | None = None,
) -> float:
    value = payload[key]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ScenarioValidationError(f"{key} must be a number")
    resolved = float(value)
    if min_value is not None and resolved < min_value:
        qualifier = f">= {min_value}"
        raise ScenarioValidationError(f"{key} must be {qualifier}")
    return resolved


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload[key]
    if not isinstance(value, str):
        raise ScenarioValidationError(f"{key} must be a string")
    stripped = value.strip()
    if not stripped:
        raise ScenarioValidationError(f"{key} must not be empty")
    return stripped


def _require_enum(enum_type: type[StrEnum], payload: Mapping[str, object], key: str) -> StrEnum:
    value = _require_str(payload, key)
    try:
        return enum_type(value)
    except ValueError as exc:
        allowed = ", ".join(member.value for member in enum_type)
        raise ScenarioValidationError(
            f"{key} must be one of: {allowed}"
        ) from exc


@dataclass(frozen=True, slots=True)
class LoadTestScenario:
    scenario_name: str
    duration_seconds: int
    warmup_seconds: int
    cooldown_seconds: int
    broker_count: int
    http_clients_per_broker: int
    target_mib_per_sec_per_broker: float
    request_timeout_ms: int
    record_size_bytes: int
    topic_partitions_per_request: int
    records_per_topic_partition_per_request: int
    topic_count: int
    total_partition_count: int
    partitions_per_topic: int | None
    request_distribution: RequestDistribution
    owner_set_size: int
    routing_policy: RoutingPolicy
    request_grouping_policy: RequestGroupingPolicy
    broker_locality_mode: BrokerLocalityMode
    load_shape_seed: int
    oxia_mode: OxiaMode
    oxia_dataserver_count: int
    oxia_replication_factor: int
    oxia_initial_shard_count: int
    minio_bucket: str | None
    batch_max_bytes: int
    batch_max_delay_ms: int
    batch_max_buffer_bytes: int
    writer_metadata_parallelism: int
    precreate_partitions: bool
    keep_stack_running: bool
    consumer_enabled: bool
    consumer_count: int
    consume_http_clients_per_broker: int
    consume_target_mib_per_sec_per_broker: float
    consume_max_wait_ms: int
    consume_partition_max_bytes: int
    compactor_enabled: bool
    compactor_count: int
    compactor_workers: int

    @property
    def total_http_clients(self) -> int:
        return self.broker_count * self.http_clients_per_broker

    @property
    def records_per_request(self) -> int:
        return (
            self.topic_partitions_per_request
            * self.records_per_topic_partition_per_request
        )

    def topic_name(self, topic_index: int) -> str:
        if topic_index < 0 or topic_index >= self.topic_count:
            raise IndexError("topic_index out of range")
        return f"{self.scenario_name}-topic-{topic_index:04d}"

    def partition_count_for_topic(self, topic_index: int) -> int:
        if topic_index < 0 or topic_index >= self.topic_count:
            raise IndexError("topic_index out of range")
        if self.partitions_per_topic is not None:
            return self.partitions_per_topic
        base = self.total_partition_count // self.topic_count
        remainder = self.total_partition_count % self.topic_count
        return base + (1 if topic_index < remainder else 0)

    def iter_topic_partition_names(self) -> list[tuple[str, int]]:
        topic_partitions: list[tuple[str, int]] = []
        for topic_index in range(self.topic_count):
            topic_name = self.topic_name(topic_index)
            for partition in range(self.partition_count_for_topic(topic_index)):
                topic_partitions.append((topic_name, partition))
        return topic_partitions

    @classmethod
    def from_path(cls, path: str | Path) -> "LoadTestScenario":
        scenario_path = Path(path)
        try:
            payload = json.loads(scenario_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            raise
        except json.JSONDecodeError as exc:
            raise ScenarioValidationError(
                f"invalid JSON in {scenario_path}: {exc.msg}"
            ) from exc
        return cls.from_dict(payload)

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "LoadTestScenario":
        data = dict(_DEFAULTS)
        raw = dict(_require_mapping(payload))
        if raw.get("partitions_per_topic") is None:
            raw.pop("partitions_per_topic", None)
        if raw.get("total_partition_count") is None:
            raw.pop("total_partition_count", None)

        unexpected = set(raw) - _ALLOWED_FIELDS
        if unexpected:
            raise ScenarioValidationError(
                f"unexpected scenario fields: {_format_fields(unexpected)}"
            )

        missing = _REQUIRED_FIELDS - set(raw)
        if missing:
            raise ScenarioValidationError(
                f"missing required scenario fields: {_format_fields(missing)}"
            )

        if not (_PARTITION_LAYOUT_FIELDS & set(raw)):
            raise ScenarioValidationError(
                "scenario must define either partitions_per_topic or total_partition_count"
            )

        data.update(raw)

        scenario_name = _require_str(data, "scenario_name")
        if not _SCENARIO_NAME_RE.fullmatch(scenario_name):
            raise ScenarioValidationError(
                "scenario_name must match ^[A-Za-z0-9][A-Za-z0-9._-]*$"
            )

        duration_seconds = _require_int(data, "duration_seconds", min_value=1)
        warmup_seconds = _require_int(data, "warmup_seconds", min_value=0)
        cooldown_seconds = _require_int(data, "cooldown_seconds", min_value=0)
        broker_count = _require_int(data, "broker_count", min_value=1)
        http_clients_per_broker = _require_int(
            data,
            "http_clients_per_broker",
            min_value=1,
        )
        target_mib_per_sec_per_broker = _require_float(
            data,
            "target_mib_per_sec_per_broker",
            min_value=0.000001,
        )
        request_timeout_ms = _require_int(data, "request_timeout_ms", min_value=1)
        record_size_bytes = _require_int(data, "record_size_bytes", min_value=1)
        topic_partitions_per_request = _require_int(
            data,
            "topic_partitions_per_request",
            min_value=1,
        )
        records_per_topic_partition_per_request = _require_int(
            data,
            "records_per_topic_partition_per_request",
            min_value=1,
        )
        topic_count = _require_int(data, "topic_count", min_value=1)
        owner_set_size = _require_int(data, "owner_set_size", min_value=1)
        load_shape_seed = _require_int(data, "load_shape_seed", min_value=0)
        oxia_dataserver_count = _require_int(data, "oxia_dataserver_count", min_value=1)
        oxia_replication_factor = _require_int(
            data,
            "oxia_replication_factor",
            min_value=1,
        )
        oxia_initial_shard_count = _require_int(
            data,
            "oxia_initial_shard_count",
            min_value=1,
        )
        minio_bucket: str | None = None
        if "minio_bucket" in raw and raw.get("minio_bucket") is not None:
            minio_bucket = _require_str(data, "minio_bucket")
        batch_max_bytes = _require_int(data, "batch_max_bytes", min_value=1)
        batch_max_delay_ms = _require_int(data, "batch_max_delay_ms", min_value=1)
        batch_max_buffer_bytes = _require_int(
            data,
            "batch_max_buffer_bytes",
            min_value=1,
        )
        writer_metadata_parallelism = _require_int(
            data,
            "writer_metadata_parallelism",
            min_value=1,
        )
        consumer_count = _require_int(data, "consumer_count", min_value=0)
        consume_http_clients_per_broker = _require_int(
            data,
            "consume_http_clients_per_broker",
            min_value=0,
        )
        consume_target_mib_per_sec_per_broker = _require_float(
            data,
            "consume_target_mib_per_sec_per_broker",
            min_value=0.0,
        )
        consume_max_wait_ms = _require_int(data, "consume_max_wait_ms", min_value=0)
        consume_partition_max_bytes = _require_int(
            data,
            "consume_partition_max_bytes",
            min_value=1,
        )
        compactor_count = _require_int(data, "compactor_count", min_value=0)
        compactor_workers = _require_int(data, "compactor_workers", min_value=1)
        precreate_partitions = _require_bool(data, "precreate_partitions")
        keep_stack_running = _require_bool(data, "keep_stack_running")
        consumer_enabled = _require_bool(data, "consumer_enabled")
        compactor_enabled = _require_bool(data, "compactor_enabled")
        if consume_target_mib_per_sec_per_broker > 0:
            if "consumer_enabled" not in raw and "consumer_count" not in raw:
                consumer_enabled = True
                if consumer_count == 0:
                    consumer_count = 1
            if consume_http_clients_per_broker == 0:
                consume_http_clients_per_broker = http_clients_per_broker
        if consumer_count == 0 and consumer_enabled:
            consumer_count = 1
        elif consumer_count > 0:
            consumer_enabled = True
        if compactor_count == 0 and compactor_enabled:
            compactor_count = 1
        elif compactor_count > 0:
            compactor_enabled = True

        request_distribution = _require_enum(
            RequestDistribution,
            data,
            "request_distribution",
        )
        routing_policy = _require_enum(RoutingPolicy, data, "routing_policy")
        request_grouping_policy = _require_enum(
            RequestGroupingPolicy,
            data,
            "request_grouping_policy",
        )
        broker_locality_mode = _require_enum(
            BrokerLocalityMode,
            data,
            "broker_locality_mode",
        )
        oxia_mode = _require_enum(OxiaMode, data, "oxia_mode")

        partitions_per_topic: int | None = None
        if "partitions_per_topic" in raw:
            partitions_per_topic = _require_int(raw, "partitions_per_topic", min_value=1)

        total_partition_count_input: int | None = None
        if "total_partition_count" in raw:
            total_partition_count_input = _require_int(
                raw,
                "total_partition_count",
                min_value=1,
            )

        if partitions_per_topic is None and total_partition_count_input is None:
            raise ScenarioValidationError(
                "scenario must define either partitions_per_topic or total_partition_count"
            )

        resolved_total_partition_count = (
            topic_count * partitions_per_topic
            if partitions_per_topic is not None
            else total_partition_count_input
        )
        if resolved_total_partition_count is None:
            raise ScenarioValidationError("failed to resolve total_partition_count")
        if total_partition_count_input is not None and partitions_per_topic is not None:
            expected = topic_count * partitions_per_topic
            if expected != total_partition_count_input:
                raise ScenarioValidationError(
                    "total_partition_count must equal topic_count * partitions_per_topic"
                )

        if owner_set_size > broker_count:
            raise ScenarioValidationError(
                "owner_set_size must be <= broker_count"
            )
        if topic_partitions_per_request > resolved_total_partition_count:
            raise ScenarioValidationError(
                "topic_partitions_per_request must be <= total_partition_count"
            )
        if request_distribution is RequestDistribution.SINGLE_HOT_PARTITION:
            if topic_partitions_per_request != 1:
                raise ScenarioValidationError(
                    "single_hot_partition requires topic_partitions_per_request = 1"
                )

        if routing_policy is RoutingPolicy.UNRESTRICTED_FANOUT:
            if owner_set_size != broker_count:
                raise ScenarioValidationError(
                    "unrestricted_fanout requires owner_set_size = broker_count"
                )

        if broker_locality_mode is BrokerLocalityMode.PAIRED_BROKER:
            if consumer_count != broker_count:
                raise ScenarioValidationError(
                    "paired_broker locality requires consumer_count = broker_count"
                )
            if owner_set_size != 1:
                raise ScenarioValidationError(
                    "paired_broker locality requires owner_set_size = 1"
                )

        if batch_max_buffer_bytes < batch_max_bytes:
            raise ScenarioValidationError(
                "batch_max_buffer_bytes must be >= batch_max_bytes"
            )

        if oxia_mode is OxiaMode.STANDALONE:
            if oxia_dataserver_count != 1:
                raise ScenarioValidationError(
                    "standalone Oxia requires oxia_dataserver_count = 1"
                )
            if oxia_replication_factor != 1:
                raise ScenarioValidationError(
                    "standalone Oxia requires oxia_replication_factor = 1"
                )
        else:
            if oxia_replication_factor > oxia_dataserver_count:
                raise ScenarioValidationError(
                    "clustered Oxia requires oxia_replication_factor <= oxia_dataserver_count"
                )

        return cls(
            scenario_name=scenario_name,
            duration_seconds=duration_seconds,
            warmup_seconds=warmup_seconds,
            cooldown_seconds=cooldown_seconds,
            broker_count=broker_count,
            http_clients_per_broker=http_clients_per_broker,
            target_mib_per_sec_per_broker=target_mib_per_sec_per_broker,
            request_timeout_ms=request_timeout_ms,
            record_size_bytes=record_size_bytes,
            topic_partitions_per_request=topic_partitions_per_request,
            records_per_topic_partition_per_request=records_per_topic_partition_per_request,
            topic_count=topic_count,
            total_partition_count=resolved_total_partition_count,
            partitions_per_topic=partitions_per_topic,
            request_distribution=request_distribution,
            owner_set_size=owner_set_size,
            routing_policy=routing_policy,
            request_grouping_policy=request_grouping_policy,
            broker_locality_mode=broker_locality_mode,
            load_shape_seed=load_shape_seed,
            oxia_mode=oxia_mode,
            oxia_dataserver_count=oxia_dataserver_count,
            oxia_replication_factor=oxia_replication_factor,
            oxia_initial_shard_count=oxia_initial_shard_count,
            minio_bucket=minio_bucket,
            batch_max_bytes=batch_max_bytes,
            batch_max_delay_ms=batch_max_delay_ms,
            batch_max_buffer_bytes=batch_max_buffer_bytes,
            writer_metadata_parallelism=writer_metadata_parallelism,
            precreate_partitions=precreate_partitions,
            keep_stack_running=keep_stack_running,
            consumer_enabled=consumer_enabled,
            consumer_count=consumer_count,
            consume_http_clients_per_broker=consume_http_clients_per_broker,
            consume_target_mib_per_sec_per_broker=consume_target_mib_per_sec_per_broker,
            consume_max_wait_ms=consume_max_wait_ms,
            consume_partition_max_bytes=consume_partition_max_bytes,
            compactor_enabled=compactor_enabled,
            compactor_count=compactor_count,
            compactor_workers=compactor_workers,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "scenario_name": self.scenario_name,
            "duration_seconds": self.duration_seconds,
            "warmup_seconds": self.warmup_seconds,
            "cooldown_seconds": self.cooldown_seconds,
            "broker_count": self.broker_count,
            "http_clients_per_broker": self.http_clients_per_broker,
            "target_mib_per_sec_per_broker": self.target_mib_per_sec_per_broker,
            "request_timeout_ms": self.request_timeout_ms,
            "record_size_bytes": self.record_size_bytes,
            "topic_partitions_per_request": self.topic_partitions_per_request,
            "records_per_topic_partition_per_request": self.records_per_topic_partition_per_request,
            "topic_count": self.topic_count,
            "partitions_per_topic": self.partitions_per_topic,
            "total_partition_count": self.total_partition_count,
            "request_distribution": self.request_distribution.value,
            "owner_set_size": self.owner_set_size,
            "routing_policy": self.routing_policy.value,
            "request_grouping_policy": self.request_grouping_policy.value,
            "broker_locality_mode": self.broker_locality_mode.value,
            "load_shape_seed": self.load_shape_seed,
            "oxia_mode": self.oxia_mode.value,
            "oxia_dataserver_count": self.oxia_dataserver_count,
            "oxia_replication_factor": self.oxia_replication_factor,
            "oxia_initial_shard_count": self.oxia_initial_shard_count,
            "minio_bucket": self.minio_bucket,
            "batch_max_bytes": self.batch_max_bytes,
            "batch_max_delay_ms": self.batch_max_delay_ms,
            "batch_max_buffer_bytes": self.batch_max_buffer_bytes,
            "writer_metadata_parallelism": self.writer_metadata_parallelism,
            "precreate_partitions": self.precreate_partitions,
            "keep_stack_running": self.keep_stack_running,
            "consumer_enabled": self.consumer_enabled,
            "consumer_count": self.consumer_count,
            "consume_http_clients_per_broker": self.consume_http_clients_per_broker,
            "consume_target_mib_per_sec_per_broker": self.consume_target_mib_per_sec_per_broker,
            "consume_max_wait_ms": self.consume_max_wait_ms,
            "consume_partition_max_bytes": self.consume_partition_max_bytes,
            "compactor_enabled": self.compactor_enabled,
            "compactor_count": self.compactor_count,
            "compactor_workers": self.compactor_workers,
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2, sort_keys=True) + "\n"

    def write_json(self, path: str | Path) -> None:
        output_path = Path(path)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(self.to_json(), encoding="utf-8")
