from __future__ import annotations

import os

from .leaderless_log_metrics import LeaderlessLogMetrics


def _optional_env_str(name: str) -> str | None:
    value = os.environ.get(name)
    if value is None:
        return None
    stripped = value.strip()
    if stripped == "":
        return None
    return stripped


def _require_env_str(name: str) -> str:
    value = _optional_env_str(name)
    if value is None:
        raise ValueError(f"{name} must be set when loadtest metrics are enabled")
    return value


def _require_env_int(name: str) -> int:
    value = _require_env_str(name)
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc


def _require_env_float(name: str) -> float:
    value = _require_env_str(name)
    try:
        return float(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc


def _require_env_bool(name: str) -> bool:
    value = _require_env_str(name).lower()
    if value in {"1", "true"}:
        return True
    if value in {"0", "false"}:
        return False
    raise ValueError(f"{name} must be one of: 1, 0, true, false")


def configure_loadtest_metrics_from_env(metrics: LeaderlessLogMetrics) -> None:
    scenario_name = _optional_env_str("LLOG_LOADTEST_SCENARIO_NAME")
    if scenario_name is None:
        return

    partitions_per_topic = _optional_env_str("LLOG_LOADTEST_PARTITIONS_PER_TOPIC")
    metrics.configure_loadtest_scenario(
        run_id=_optional_env_str("LLOG_LOADTEST_RUN_ID"),
        scenario_name=scenario_name,
        duration_seconds=_require_env_int("LLOG_LOADTEST_DURATION_SECONDS"),
        warmup_seconds=_require_env_int("LLOG_LOADTEST_WARMUP_SECONDS"),
        cooldown_seconds=_require_env_int("LLOG_LOADTEST_COOLDOWN_SECONDS"),
        broker_count=_require_env_int("LLOG_LOADTEST_BROKER_COUNT"),
        http_clients_per_broker=_require_env_int("LLOG_LOADTEST_HTTP_CLIENTS_PER_BROKER"),
        target_mib_per_sec_per_broker=_require_env_float(
            "LLOG_LOADTEST_TARGET_MIB_PER_SEC_PER_BROKER"
        ),
        request_timeout_ms=_require_env_int("LLOG_LOADTEST_REQUEST_TIMEOUT_MS"),
        record_size_bytes=_require_env_int("LLOG_LOADTEST_RECORD_SIZE_BYTES"),
        topic_partitions_per_request=_require_env_int(
            "LLOG_LOADTEST_TOPIC_PARTITIONS_PER_REQUEST"
        ),
        records_per_topic_partition_per_request=_require_env_int(
            "LLOG_LOADTEST_RECORDS_PER_TOPIC_PARTITION_PER_REQUEST"
        ),
        topic_count=_require_env_int("LLOG_LOADTEST_TOPIC_COUNT"),
        total_partition_count=_require_env_int("LLOG_LOADTEST_TOTAL_PARTITION_COUNT"),
        partitions_per_topic=(
            None if partitions_per_topic is None else int(partitions_per_topic)
        ),
        request_distribution=_require_env_str("LLOG_LOADTEST_REQUEST_DISTRIBUTION"),
        owner_set_size=_require_env_int("LLOG_LOADTEST_OWNER_SET_SIZE"),
        routing_policy=_require_env_str("LLOG_LOADTEST_ROUTING_POLICY"),
        request_grouping_policy=_require_env_str("LLOG_LOADTEST_REQUEST_GROUPING_POLICY"),
        load_shape_seed=_require_env_int("LLOG_LOADTEST_LOAD_SHAPE_SEED"),
        oxia_mode=_require_env_str("LLOG_LOADTEST_OXIA_MODE"),
        oxia_dataserver_count=_require_env_int("LLOG_LOADTEST_OXIA_DATASERVER_COUNT"),
        oxia_replication_factor=_require_env_int("LLOG_LOADTEST_OXIA_REPLICATION_FACTOR"),
        oxia_initial_shard_count=_require_env_int("LLOG_LOADTEST_OXIA_INITIAL_SHARD_COUNT"),
        batch_max_bytes=_require_env_int("LLOG_LOADTEST_BATCH_MAX_BYTES"),
        batch_max_delay_ms=_require_env_int("LLOG_LOADTEST_BATCH_MAX_DELAY_MS"),
        batch_max_buffer_bytes=_require_env_int("LLOG_LOADTEST_BATCH_MAX_BUFFER_BYTES"),
        precreate_partitions=_require_env_bool("LLOG_LOADTEST_PRECREATE_PARTITIONS"),
        keep_stack_running=_require_env_bool("LLOG_LOADTEST_KEEP_STACK_RUNNING"),
    )


__all__ = ["configure_loadtest_metrics_from_env"]
