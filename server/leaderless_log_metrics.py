from __future__ import annotations

import json
import threading
import time
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from .s3_billing import (
    DEFAULT_BUCKET_USAGE_REFRESH_INTERVAL_SECONDS,
    DEFAULT_S3_PRICING_MODEL,
    bytes_to_decimal_gb,
    estimate_monthly_storage_cost_usd,
    estimate_request_cost_usd,
)

_BATCH_FLUSH_DURATION_BUCKETS = (
    0.0005,
    0.001,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
)
_BATCH_QUEUE_WAIT_BUCKETS = (
    0.0005,
    0.001,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
)
_BATCH_COUNT_BUCKETS = (
    1.0,
    2.0,
    4.0,
    8.0,
    16.0,
    32.0,
    64.0,
    128.0,
    256.0,
    512.0,
    1024.0,
)
_BYTE_SIZE_BUCKETS = (
    128.0,
    512.0,
    1024.0,
    4096.0,
    16384.0,
    65536.0,
    262144.0,
    1048576.0,
    4194304.0,
    16777216.0,
    67108864.0,
    268435456.0,
    1073741824.0,
)
_OPERATION_DURATION_BUCKETS = (
    0.0005,
    0.001,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
)
_COMPACTION_COUNT_BUCKETS = (
    1.0,
    2.0,
    5.0,
    10.0,
    25.0,
    50.0,
    100.0,
    250.0,
    500.0,
    1000.0,
    2500.0,
    5000.0,
    10000.0,
    25000.0,
    50000.0,
    100000.0,
)
_COMPACTION_PENDING_STATES = (
    "WRITING_COMPACTED_INDEX",
    "DELETING_OLD",
    "UPDATING_CURSOR",
)
_LOADTEST_INFO_LABEL_NAMES = (
    "run_id",
    "scenario_name",
    "request_distribution",
    "routing_policy",
    "request_grouping_policy",
    "oxia_mode",
    "precreate_partitions",
    "keep_stack_running",
)
_LOADTEST_GAUGE_HELP = {
    "warmup_seconds": "Configured warmup duration before the measured load window starts.",
    "duration_seconds": "Configured steady-state load duration.",
    "cooldown_seconds": "Configured cooldown duration after the measured load window ends.",
    "broker_count": "Configured broker count for the loadtest run.",
    "http_clients_per_broker": "Configured HTTP client worker count per broker.",
    "total_http_clients": "Total configured HTTP client workers across all brokers.",
    "target_mib_per_sec_per_broker": "Configured MiB/sec target per broker.",
    "target_mib_per_sec_total": "Total configured MiB/sec target across all brokers.",
    "request_timeout_ms": "Configured HTTP request timeout in milliseconds.",
    "record_size_bytes": "Configured payload size of one record in bytes.",
    "topic_partitions_per_request": "Configured topic-partition count per produce request.",
    "records_per_topic_partition_per_request": "Configured record count per topic-partition in one request.",
    "records_per_request": "Total configured record count in one produce request.",
    "topic_count": "Configured topic count for the run.",
    "partitions_per_topic": "Configured partitions per topic when the layout is uniform.",
    "total_partition_count": "Configured total partition count across all topics.",
    "owner_set_size": "Configured owner-set size used by rendezvous routing.",
    "load_shape_seed": "Configured deterministic load-shape seed.",
    "oxia_dataserver_count": "Configured Oxia dataserver count.",
    "oxia_replication_factor": "Configured Oxia replication factor.",
    "oxia_initial_shard_count": "Configured Oxia initial shard count.",
    "batch_max_bytes": "Configured broker batch flush byte threshold.",
    "batch_max_delay_ms": "Configured broker batch flush delay threshold in milliseconds.",
    "batch_max_buffer_bytes": "Configured broker batch backpressure buffer limit in bytes.",
}
_LOADTEST_PHASE_VALUE_KEYS = (
    ("warmup", "warmup_seconds"),
    ("steady", "duration_seconds"),
    ("cooldown", "cooldown_seconds"),
)


def _escape_help(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\n", "\\n")


def _escape_label_value(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _format_number(value: float | int) -> str:
    rendered = float(value)
    if rendered.is_integer():
        return str(int(rendered))
    return format(rendered, ".17g")


def _now_ms() -> int:
    return int(time.time() * 1000)


@dataclass
class _Histogram:
    bucket_bounds: tuple[float, ...]
    count: int = 0
    total: float = 0.0
    bucket_counts: list[int] = field(init=False)

    def __post_init__(self) -> None:
        self.bucket_counts = [0 for _ in self.bucket_bounds]

    @classmethod
    def create(cls, buckets: Sequence[float]) -> "_Histogram":
        return cls(bucket_bounds=tuple(float(bucket) for bucket in buckets))

    def observe(self, value: float) -> None:
        self.count += 1
        self.total += value
        for index, bound in enumerate(self.bucket_bounds):
            if value <= bound:
                self.bucket_counts[index] += 1

    def snapshot(self) -> dict[str, Any]:
        return {
            "count": self.count,
            "total": self.total,
            "buckets": {
                str(bound): count
                for bound, count in zip(self.bucket_bounds, self.bucket_counts)
            },
        }


class LeaderlessLogMetrics:
    CONTENT_TYPE = "application/json"
    PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"

    def __init__(
        self,
        *,
        started_at_ms: int | None = None,
        enable_compaction_partition_metrics: bool = False,
    ) -> None:
        self._lock = threading.Lock()
        self._service_kind: str | None = None
        self._broker_roles: tuple[str, ...] = ()
        self._broker_id: str | None = None
        self._host: str | None = None
        self._port: int | None = None
        self._http_request_queue_size: int | None = None
        self._started_at_ms = started_at_ms if started_at_ms is not None else _now_ms()
        self._compaction_partition_metrics_enabled = enable_compaction_partition_metrics
        self._batch_settings = {
            "max_bytes": None,
            "max_delay_ms": None,
            "max_buffer_bytes": None,
            "upload_parallelism": None,
            "max_waiters": None,
        }

        self._http_inbound_requests = 0
        self._http_accepted_produce_requests = 0
        self._http_rejected_produce_requests = 0
        self._http_malformed_request_count = 0
        self._http_response_status_counts: dict[str, int] = defaultdict(int)
        self._http_backpressure_rejected_count = 0
        self._http_records_accepted = 0
        self._http_request_payload_bytes_accepted = 0
        self._http_topics_seen: set[str] = set()
        self._http_topic_partitions_seen: set[tuple[str, int]] = set()
        self._http_inflight_requests = 0
        self._http_connections_current = 0
        self._http_connections_peak = 0
        self._http_connections_accepted_total = 0
        self._http_connections_closed_total = 0
        self._http_connection_duration_seconds = _Histogram.create(_OPERATION_DURATION_BUCKETS)
        self._http_request_duration_seconds_count = 0
        self._http_request_duration_seconds_total = 0.0
        self._http_request_stage_duration_seconds: dict[tuple[str, str], _Histogram] = {}
        self._http_transport_errors_total: dict[tuple[str, str, str], int] = defaultdict(int)

        self._http_consume_requests_total = 0
        self._http_consume_request_errors_total = 0
        self._http_consume_records_returned_total = 0
        self._http_consume_bytes_returned_total = 0
        self._http_consume_request_duration_seconds = _Histogram.create(
            _OPERATION_DURATION_BUCKETS
        )
        self._http_consume_partition_results_total: dict[str, int] = defaultdict(int)
        self._http_consume_blob_cache_hits_total = 0
        self._http_consume_blob_cache_misses_total = 0
        self._http_consume_blob_cache_full_object_gets_total = 0
        self._http_consume_blob_cache_range_gets_total = 0
        self._http_consume_blob_cache_request_peak_bytes = _Histogram.create(
            _BYTE_SIZE_BUCKETS
        )
        self._http_consume_long_poll_waiters_current = 0
        self._http_consume_long_poll_hits_total = 0
        self._http_consume_long_poll_timeouts_total = 0
        self._http_consume_backpressure_rejections_total = 0

        self._batch_append_calls_enqueued = 0
        self._batch_append_groups_enqueued = 0
        self._batch_append_payload_bytes_enqueued_total = 0
        self._batch_buffered_payload_bytes_current = 0
        self._batch_buffered_payload_bytes_peak = 0
        self._batch_queued_payload_bytes_current = 0
        self._batch_inflight_flush_bytes_current = 0
        self._batch_uploading_bytes_current = 0
        self._batch_uploaded_commit_queue_bytes_current = 0
        self._batch_committing_bytes_current = 0
        self._batch_pending_batches_current = 0
        self._batch_sealed_batches_current = 0
        self._batch_oldest_pending_started_monotonic: float | None = None
        self._batch_flush_count = 0
        self._batch_flush_count_by_trigger: dict[str, int] = defaultdict(int)
        self._batch_flush_result_counts: dict[str, int] = defaultdict(int)
        self._batch_flushes_total: dict[tuple[str, str], int] = defaultdict(int)
        self._batch_flush_duration_seconds = _Histogram.create(_BATCH_FLUSH_DURATION_BUCKETS)
        self._batch_flush_duration_seconds_by_trigger: dict[str, _Histogram] = {}
        self._batch_seal_to_flush_start_seconds = _Histogram.create(_BATCH_QUEUE_WAIT_BUCKETS)
        self._batch_groups_per_flush = _Histogram.create(_BATCH_COUNT_BUCKETS)
        self._batch_waiters_per_flush = _Histogram.create(_BATCH_COUNT_BUCKETS)
        self._batch_records_per_flush_total = 0
        self._batch_bytes_per_flush_total = 0
        self._batch_flush_failures = 0
        self._batch_partition_initialize_attempts = 0
        self._batch_partition_initialize_successes = 0
        self._batch_partition_initialize_failures = 0
        self._batch_partition_initialize_cache_hits = 0
        self._batch_partition_initialize_cache_misses = 0
        self._batch_partition_initialize_duration_seconds: dict[str, _Histogram] = {}
        self._batch_partition_initialize_lock_wait_seconds: dict[str, _Histogram] = {}
        self._batch_queue_wait_seconds = _Histogram.create(_BATCH_QUEUE_WAIT_BUCKETS)
        self._batch_commit_queue_wait_seconds = _Histogram.create(_BATCH_QUEUE_WAIT_BUCKETS)
        self._batch_append_stage_duration_seconds: dict[str, _Histogram] = {}
        self._batch_waiters_current = 0
        self._batch_backpressure_rejections = 0
        self._shared_wal_blob_count = 0
        self._shared_wal_blob_bytes_total = 0

        self._writer_append_shared_calls = 0
        self._writer_append_shared_groups_total = 0
        self._writer_append_shared_records_total = 0
        self._writer_append_shared_payload_bytes_total = 0
        self._writer_batch_oxia_write_duration_seconds: dict[tuple[str], _Histogram] = {}
        self._writer_stage_duration_seconds: dict[tuple[str, str], _Histogram] = {}
        self._writer_metadata_parallelism = 1

        self._oxia_offsets_assigned = 0
        self._oxia_offset_ranges_committed = 0
        self._oxia_index_entries_written = 0
        self._oxia_meta_control_reads = 0
        self._oxia_meta_control_cas_attempts = 0
        self._oxia_meta_control_cas_successes = 0
        self._oxia_meta_control_cas_conflicts = 0
        self._oxia_pending_append_recoveries = 0
        self._oxia_pending_append_materializations = 0
        self._oxia_client_errors_by_type: dict[str, int] = defaultdict(int)
        self._oxia_operations: dict[tuple[str, str], int] = defaultdict(int)
        self._oxia_operation_duration_seconds_total: dict[tuple[str, str], float] = defaultdict(float)
        self._oxia_operation_duration_seconds_histograms: dict[tuple[str, str], _Histogram] = {}

        self._s3_put_request_count = 0
        self._s3_put_uploaded_bytes = 0
        self._s3_put_latency_seconds_total = 0.0
        self._s3_put_failures = 0
        self._s3_operations: dict[tuple[str, str], int] = defaultdict(int)
        self._s3_operation_duration_seconds_total: dict[tuple[str, str], float] = defaultdict(float)
        self._s3_operation_duration_seconds_histograms: dict[tuple[str, str], _Histogram] = {}
        self._s3_pricing_model = DEFAULT_S3_PRICING_MODEL.identifier
        self._s3_storage_usd_per_gb_month = DEFAULT_S3_PRICING_MODEL.storage_usd_per_gb_month
        self._s3_put_usd_per_1000 = DEFAULT_S3_PRICING_MODEL.put_usd_per_1000
        self._s3_get_usd_per_1000 = DEFAULT_S3_PRICING_MODEL.get_usd_per_1000
        self._s3_bucket_usage_refresh_interval_seconds = (
            DEFAULT_BUCKET_USAGE_REFRESH_INTERVAL_SECONDS
        )
        self._s3_bucket_usage_last_refreshed_at_ms: int | None = None
        self._s3_bucket_usage_scan_success: bool | None = None
        self._s3_bucket_usage_scan_error: str | None = None
        self._s3_bucket_object_count = 0
        self._s3_bucket_stored_bytes = 0
        self._s3_bucket_usage_refresh_failures_total = 0

        self._compactor_id: str | None = None
        self._compactor_status = "ok"
        self._compactor_workers = 0
        self._compactor_discovery_interval_ms: int | None = None
        self._compactor_configured_targets = 0
        self._compactor_discovered_targets = 0
        self._compactor_known_targets = 0
        self._compactor_inflight = 0
        self._compactor_last_discovery_at_ms: int | None = None
        self._compactor_last_loop_started_at_ms: int | None = None
        self._compactor_last_success_at_ms: int | None = None
        self._compactor_scheduler_loop_count = 0
        self._compactor_scheduler_pass_duration_seconds = _Histogram.create(
            _OPERATION_DURATION_BUCKETS
        )
        self._compactor_discovery_scans = 0
        self._compactor_discovery_additions = 0
        self._compactor_discovery_duration_seconds = _Histogram.create(
            _OPERATION_DURATION_BUCKETS
        )
        self._compactor_attempts_total: dict[str, int] = defaultdict(int)
        self._compactor_attempt_duration_seconds: dict[str, _Histogram] = {}
        self._compactor_consecutive_error_count = 0
        self._compactor_claim_attempts = 0
        self._compactor_claim_acquired = 0
        self._compactor_claim_busy = 0
        self._compactor_claim_hold_duration_seconds = _Histogram.create(
            _OPERATION_DURATION_BUCKETS
        )

        self._compaction_runs_total: dict[str, int] = defaultdict(int)
        self._compaction_duration_seconds: dict[str, _Histogram] = {}
        self._compaction_inflight = 0
        self._compaction_lag_offsets: dict[tuple[str, int], int] = {}
        self._compaction_last_success_timestamp_seconds: float | None = None
        self._compaction_pending_by_partition: dict[tuple[str, int], tuple[str, int]] = {}
        self._compaction_recoveries_total: dict[str, int] = defaultdict(int)
        self._compaction_compacted_records_total = 0
        self._compaction_input_bytes_total = 0
        self._compaction_output_bytes_total = 0
        self._compaction_stage_duration_seconds: dict[tuple[str, str], _Histogram] = {}
        self._compaction_candidate_entries = _Histogram.create(_COMPACTION_COUNT_BUCKETS)
        self._compaction_candidate_records = _Histogram.create(_COMPACTION_COUNT_BUCKETS)
        self._compaction_candidate_span_offsets = _Histogram.create(
            _COMPACTION_COUNT_BUCKETS
        )
        self._compaction_index_keys_deleted_total = 0

        self._loadtest_run_id: str | None = None
        self._loadtest_info = {
            "scenario_name": None,
            "request_distribution": None,
            "routing_policy": None,
            "request_grouping_policy": None,
            "oxia_mode": None,
            "precreate_partitions": None,
            "keep_stack_running": None,
        }
        self._loadtest_values: dict[str, int | float] = {}

    def configure_broker(
        self,
        *,
        broker_id: str,
        host: str,
        port: int,
        request_queue_size: int | None = None,
        started_at_ms: int | None = None,
        roles: tuple[str, ...] = (),
    ) -> None:
        with self._lock:
            self._service_kind = "broker"
            self._broker_id = broker_id
            self._host = host
            self._port = port
            self._http_request_queue_size = request_queue_size
            if started_at_ms is not None:
                self._started_at_ms = started_at_ms
            if roles:
                self._broker_roles = tuple(roles)

    def configure_compactor(
        self,
        *,
        compactor_id: str,
        host: str,
        port: int,
        workers: int,
        discovery_interval_ms: int,
        started_at_ms: int | None = None,
    ) -> None:
        with self._lock:
            self._service_kind = "compactor"
            self._compactor_id = compactor_id
            self._host = host
            self._port = port
            self._compactor_workers = workers
            self._compactor_discovery_interval_ms = discovery_interval_ms
            if started_at_ms is not None:
                self._started_at_ms = started_at_ms

    def configure_batching(
        self,
        *,
        max_bytes: int,
        max_delay_ms: int,
        max_buffer_bytes: int,
        upload_parallelism: int | None = None,
        max_waiters: int | None = None,
    ) -> None:
        with self._lock:
            self._batch_settings = {
                "max_bytes": max_bytes,
                "max_delay_ms": max_delay_ms,
                "max_buffer_bytes": max_buffer_bytes,
                "upload_parallelism": upload_parallelism,
                "max_waiters": max_waiters,
            }

    def configure_loadtest_scenario(
        self,
        *,
        run_id: str | None,
        scenario_name: str,
        duration_seconds: int,
        warmup_seconds: int,
        cooldown_seconds: int,
        broker_count: int,
        http_clients_per_broker: int,
        target_mib_per_sec_per_broker: float,
        request_timeout_ms: int,
        record_size_bytes: int,
        topic_partitions_per_request: int,
        records_per_topic_partition_per_request: int,
        topic_count: int,
        total_partition_count: int,
        partitions_per_topic: int | None,
        request_distribution: str,
        owner_set_size: int,
        routing_policy: str,
        request_grouping_policy: str,
        load_shape_seed: int,
        oxia_mode: str,
        oxia_dataserver_count: int,
        oxia_replication_factor: int,
        oxia_initial_shard_count: int,
        batch_max_bytes: int,
        batch_max_delay_ms: int,
        batch_max_buffer_bytes: int,
        precreate_partitions: bool,
        keep_stack_running: bool,
    ) -> None:
        values: dict[str, int | float] = {
            "warmup_seconds": warmup_seconds,
            "duration_seconds": duration_seconds,
            "cooldown_seconds": cooldown_seconds,
            "broker_count": broker_count,
            "http_clients_per_broker": http_clients_per_broker,
            "total_http_clients": broker_count * http_clients_per_broker,
            "target_mib_per_sec_per_broker": target_mib_per_sec_per_broker,
            "target_mib_per_sec_total": target_mib_per_sec_per_broker * broker_count,
            "request_timeout_ms": request_timeout_ms,
            "record_size_bytes": record_size_bytes,
            "topic_partitions_per_request": topic_partitions_per_request,
            "records_per_topic_partition_per_request": records_per_topic_partition_per_request,
            "records_per_request": (
                topic_partitions_per_request * records_per_topic_partition_per_request
            ),
            "topic_count": topic_count,
            "total_partition_count": total_partition_count,
            "owner_set_size": owner_set_size,
            "load_shape_seed": load_shape_seed,
            "oxia_dataserver_count": oxia_dataserver_count,
            "oxia_replication_factor": oxia_replication_factor,
            "oxia_initial_shard_count": oxia_initial_shard_count,
            "batch_max_bytes": batch_max_bytes,
            "batch_max_delay_ms": batch_max_delay_ms,
            "batch_max_buffer_bytes": batch_max_buffer_bytes,
        }
        if partitions_per_topic is not None:
            values["partitions_per_topic"] = partitions_per_topic

        with self._lock:
            self._loadtest_run_id = run_id
            self._loadtest_info = {
                "scenario_name": scenario_name,
                "request_distribution": request_distribution,
                "routing_policy": routing_policy,
                "request_grouping_policy": request_grouping_policy,
                "oxia_mode": oxia_mode,
                "precreate_partitions": str(precreate_partitions).lower(),
                "keep_stack_running": str(keep_stack_running).lower(),
            }
            self._loadtest_values = values

    def set_s3_bucket_usage_refresh_interval_seconds(self, value: int) -> None:
        with self._lock:
            self._s3_bucket_usage_refresh_interval_seconds = value

    def observe_s3_bucket_usage_refresh(
        self,
        *,
        refreshed_at_ms: int,
        success: bool,
        object_count: int | None = None,
        stored_bytes: int | None = None,
        error: str | None = None,
    ) -> None:
        with self._lock:
            self._s3_bucket_usage_last_refreshed_at_ms = refreshed_at_ms
            self._s3_bucket_usage_scan_success = success
            if success:
                self._s3_bucket_usage_scan_error = None
                if object_count is not None:
                    self._s3_bucket_object_count = object_count
                if stored_bytes is not None:
                    self._s3_bucket_stored_bytes = stored_bytes
                return
            self._s3_bucket_usage_scan_error = error or "unknown error"
            self._s3_bucket_usage_refresh_failures_total += 1

    def _s3_put_like_request_count_locked(self) -> int:
        return sum(
            count
            for (operation, _result), count in self._s3_operations.items()
            if operation in {"put", "list"}
        )

    def _s3_get_like_request_count_locked(self) -> int:
        return sum(
            count
            for (operation, _result), count in self._s3_operations.items()
            if operation in {"get", "range_get"}
        )

    def _s3_bucket_stored_gb_locked(self) -> float:
        return bytes_to_decimal_gb(self._s3_bucket_stored_bytes)

    def _s3_estimated_request_cost_usd_locked(self) -> float:
        return estimate_request_cost_usd(
            put_like_requests=self._s3_put_like_request_count_locked(),
            get_like_requests=self._s3_get_like_request_count_locked(),
        )

    def _s3_estimated_monthly_storage_cost_usd_locked(self) -> float:
        return estimate_monthly_storage_cost_usd(self._s3_bucket_stored_bytes)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            now_ms = _now_ms()
            now_monotonic = time.monotonic()
            pending_counts, oldest_pending_age = self._compaction_pending_snapshot_locked(
                now_ms
            )
            oldest_batch_pending_age = self._batch_oldest_pending_age_seconds_locked(
                now_monotonic
            )
            return {
                "broker": {
                    "broker_id": self._broker_id,
                    "host": self._host,
                    "port": self._port,
                    "http_request_queue_size": self._http_request_queue_size,
                    "started_at_ms": self._started_at_ms,
                    "batch_settings": dict(self._batch_settings),
                    "loadtest": self._loadtest_snapshot_locked(),
                    "roles": list(self._broker_roles),
                },
                "http": {
                    "inbound_requests": self._http_inbound_requests,
                    "accepted_produce_requests": self._http_accepted_produce_requests,
                    "rejected_produce_requests": self._http_rejected_produce_requests,
                    "malformed_request_count": self._http_malformed_request_count,
                    "response_status_counts": dict(sorted(self._http_response_status_counts.items())),
                    "backpressure_rejected_count": self._http_backpressure_rejected_count,
                    "records_accepted": self._http_records_accepted,
                    "request_payload_bytes_accepted": self._http_request_payload_bytes_accepted,
                    "distinct_topics_seen": len(self._http_topics_seen),
                    "distinct_topic_partitions_seen": len(self._http_topic_partitions_seen),
                    "inflight_requests": self._http_inflight_requests,
                    "connections_current": self._http_connections_current,
                    "connections_peak": self._http_connections_peak,
                    "connections_accepted_total": self._http_connections_accepted_total,
                    "connections_closed_total": self._http_connections_closed_total,
                    "connection_duration_seconds": self._http_connection_duration_seconds.snapshot(),
                    "request_duration_seconds_count": self._http_request_duration_seconds_count,
                    "request_duration_seconds_total": self._http_request_duration_seconds_total,
                    "request_stage_duration_seconds": {
                        f"{stage}:{result}": histogram.snapshot()
                        for (stage, result), histogram in sorted(
                            self._http_request_stage_duration_seconds.items()
                        )
                    },
                    "transport_errors_total": {
                        f"{stage}:{error_kind}:{error_type}": count
                        for (stage, error_kind, error_type), count in sorted(
                            self._http_transport_errors_total.items()
                        )
                    },
                    "consume_requests_total": self._http_consume_requests_total,
                    "consume_request_errors_total": self._http_consume_request_errors_total,
                    "consume_records_returned_total": self._http_consume_records_returned_total,
                    "consume_bytes_returned_total": self._http_consume_bytes_returned_total,
                    "consume_request_duration_seconds": (
                        self._http_consume_request_duration_seconds.snapshot()
                    ),
                    "consume_partition_results_total": dict(
                        sorted(self._http_consume_partition_results_total.items())
                    ),
                    "consume_blob_cache_hits_total": self._http_consume_blob_cache_hits_total,
                    "consume_blob_cache_misses_total": self._http_consume_blob_cache_misses_total,
                    "consume_blob_cache_full_object_gets_total": (
                        self._http_consume_blob_cache_full_object_gets_total
                    ),
                    "consume_blob_cache_range_gets_total": (
                        self._http_consume_blob_cache_range_gets_total
                    ),
                    "consume_blob_cache_request_peak_bytes": (
                        self._http_consume_blob_cache_request_peak_bytes.snapshot()
                    ),
                    "consume_long_poll_waiters_current": (
                        self._http_consume_long_poll_waiters_current
                    ),
                    "consume_long_poll_hits_total": self._http_consume_long_poll_hits_total,
                    "consume_long_poll_timeouts_total": (
                        self._http_consume_long_poll_timeouts_total
                    ),
                    "consume_backpressure_rejections_total": (
                        self._http_consume_backpressure_rejections_total
                    ),
                },
                "batching": {
                    "append_calls_enqueued": self._batch_append_calls_enqueued,
                    "append_groups_enqueued": self._batch_append_groups_enqueued,
                    "append_payload_bytes_enqueued_total": (
                        self._batch_append_payload_bytes_enqueued_total
                    ),
                    "buffered_payload_bytes_current": self._batch_buffered_payload_bytes_current,
                    "buffered_payload_bytes_peak": self._batch_buffered_payload_bytes_peak,
                    "queued_payload_bytes_current": self._batch_queued_payload_bytes_current,
                    "inflight_flush_bytes_current": self._batch_inflight_flush_bytes_current,
                    "uploading_bytes_current": self._batch_uploading_bytes_current,
                    "uploaded_commit_queue_bytes_current": (
                        self._batch_uploaded_commit_queue_bytes_current
                    ),
                    "committing_bytes_current": self._batch_committing_bytes_current,
                    "pending_batches_current": self._batch_pending_batches_current,
                    "sealed_batches_current": self._batch_sealed_batches_current,
                    "oldest_pending_batch_age_seconds": oldest_batch_pending_age,
                    "batch_flush_count": self._batch_flush_count,
                    "batch_flush_count_by_trigger": dict(
                        sorted(self._batch_flush_count_by_trigger.items())
                    ),
                    "batch_flush_result_counts": dict(
                        sorted(self._batch_flush_result_counts.items())
                    ),
                    "batch_flush_duration_seconds": self._batch_flush_duration_seconds.snapshot(),
                    "seal_to_flush_start_seconds": self._batch_seal_to_flush_start_seconds.snapshot(),
                    "groups_per_flush": self._batch_groups_per_flush.snapshot(),
                    "waiters_per_flush": self._batch_waiters_per_flush.snapshot(),
                    "records_per_flush_total": self._batch_records_per_flush_total,
                    "bytes_per_flush_total": self._batch_bytes_per_flush_total,
                    "flush_failures": self._batch_flush_failures,
                    "partition_initialize_attempts": self._batch_partition_initialize_attempts,
                    "partition_initialize_successes": self._batch_partition_initialize_successes,
                    "partition_initialize_failures": self._batch_partition_initialize_failures,
                    "partition_initialize_cache_hits": self._batch_partition_initialize_cache_hits,
                    "partition_initialize_cache_misses": self._batch_partition_initialize_cache_misses,
                    "partition_initialize_duration_seconds": {
                        result: histogram.snapshot()
                        for result, histogram in sorted(
                            self._batch_partition_initialize_duration_seconds.items()
                        )
                    },
                    "partition_initialize_lock_wait_seconds": {
                        result: histogram.snapshot()
                        for result, histogram in sorted(
                            self._batch_partition_initialize_lock_wait_seconds.items()
                        )
                    },
                    "batch_queue_wait_seconds": self._batch_queue_wait_seconds.snapshot(),
                    "batch_commit_queue_wait_seconds": (
                        self._batch_commit_queue_wait_seconds.snapshot()
                    ),
                    "append_stage_duration_seconds": {
                        stage: histogram.snapshot()
                        for stage, histogram in sorted(
                            self._batch_append_stage_duration_seconds.items()
                        )
                    },
                    "waiters_current": self._batch_waiters_current,
                    "backpressure_rejections": self._batch_backpressure_rejections,
                    "shared_wal_blob_count": self._shared_wal_blob_count,
                    "shared_wal_blob_bytes_total": self._shared_wal_blob_bytes_total,
                },
                "writer": {
                    "append_shared_calls": self._writer_append_shared_calls,
                    "append_shared_groups_total": self._writer_append_shared_groups_total,
                    "append_shared_records_total": self._writer_append_shared_records_total,
                    "append_shared_payload_bytes_total": self._writer_append_shared_payload_bytes_total,
                    "metadata_parallelism": self._writer_metadata_parallelism,
                    "batch_oxia_write_duration_seconds": {
                        result: histogram.snapshot()
                        for (result,), histogram in sorted(
                            self._writer_batch_oxia_write_duration_seconds.items()
                        )
                    },
                    "stage_duration_seconds": {
                        f"{stage}:{result}": histogram.snapshot()
                        for (stage, result), histogram in sorted(
                            self._writer_stage_duration_seconds.items()
                        )
                    },
                },
                "oxia": {
                    "offsets_assigned": self._oxia_offsets_assigned,
                    "offset_ranges_committed": self._oxia_offset_ranges_committed,
                    "index_entries_written": self._oxia_index_entries_written,
                    "meta_control_reads": self._oxia_meta_control_reads,
                    "meta_control_cas_attempts": self._oxia_meta_control_cas_attempts,
                    "meta_control_cas_successes": self._oxia_meta_control_cas_successes,
                    "meta_control_cas_conflicts": self._oxia_meta_control_cas_conflicts,
                    "pending_append_recoveries": self._oxia_pending_append_recoveries,
                    "pending_append_materializations": self._oxia_pending_append_materializations,
                    "client_errors_by_type": dict(sorted(self._oxia_client_errors_by_type.items())),
                    "operations": self._snapshot_operations(self._oxia_operations),
                    "operation_duration_seconds_total": self._snapshot_durations(
                        self._oxia_operation_duration_seconds_total
                    ),
                },
                "s3": {
                    "put_request_count": self._s3_put_request_count,
                    "put_uploaded_bytes": self._s3_put_uploaded_bytes,
                    "put_latency_seconds_total": self._s3_put_latency_seconds_total,
                    "put_failures": self._s3_put_failures,
                    "operations": self._snapshot_operations(self._s3_operations),
                    "operation_duration_seconds_total": self._snapshot_durations(
                        self._s3_operation_duration_seconds_total
                    ),
                    "billing": {
                        "pricing_model": self._s3_pricing_model,
                        "storage_usd_per_gb_month": self._s3_storage_usd_per_gb_month,
                        "put_usd_per_1000": self._s3_put_usd_per_1000,
                        "get_usd_per_1000": self._s3_get_usd_per_1000,
                        "bucket_usage_refresh_interval_seconds": self._s3_bucket_usage_refresh_interval_seconds,
                        "bucket_usage_last_refreshed_at_ms": self._s3_bucket_usage_last_refreshed_at_ms,
                        "bucket_usage_scan_success": self._s3_bucket_usage_scan_success,
                        "bucket_usage_scan_error": self._s3_bucket_usage_scan_error,
                        "bucket_object_count": self._s3_bucket_object_count,
                        "bucket_stored_bytes": self._s3_bucket_stored_bytes,
                        "bucket_stored_gb": self._s3_bucket_stored_gb_locked(),
                        "estimated_request_cost_usd": self._s3_estimated_request_cost_usd_locked(),
                        "estimated_monthly_storage_cost_usd": self._s3_estimated_monthly_storage_cost_usd_locked(),
                    },
                },
                "compactor": {
                    "compactor_id": self._compactor_id,
                    "status": self._compactor_status,
                    "host": self._host,
                    "port": self._port,
                    "started_at_ms": self._started_at_ms,
                    "workers": self._compactor_workers,
                    "discovery_interval_ms": self._compactor_discovery_interval_ms,
                    "configured_targets": self._compactor_configured_targets,
                    "discovered_targets": self._compactor_discovered_targets,
                    "known_targets": self._compactor_known_targets,
                    "inflight": self._compactor_inflight,
                    "last_discovery_at_ms": self._compactor_last_discovery_at_ms,
                    "last_loop_started_at_ms": self._compactor_last_loop_started_at_ms,
                    "last_success_at_ms": self._compactor_last_success_at_ms,
                    "scheduler_loop_count": self._compactor_scheduler_loop_count,
                    "scheduler_pass_duration_seconds": self._compactor_scheduler_pass_duration_seconds.snapshot(),
                    "discovery_scans": self._compactor_discovery_scans,
                    "discovery_additions": self._compactor_discovery_additions,
                    "discovery_duration_seconds": self._compactor_discovery_duration_seconds.snapshot(),
                    "attempts_total": dict(sorted(self._compactor_attempts_total.items())),
                    "consecutive_error_count": self._compactor_consecutive_error_count,
                    "claim_attempts": self._compactor_claim_attempts,
                    "claim_acquired": self._compactor_claim_acquired,
                    "claim_busy": self._compactor_claim_busy,
                    "claim_hold_duration_seconds": self._compactor_claim_hold_duration_seconds.snapshot(),
                },
                "compaction": {
                    "runs_total": dict(sorted(self._compaction_runs_total.items())),
                    "duration_seconds": {
                        result: histogram.snapshot()
                        for result, histogram in sorted(
                            self._compaction_duration_seconds.items()
                        )
                    },
                    "inflight": self._compaction_inflight,
                    "lag_offsets": {
                        f"{topic}:{partition}": lag_offsets
                        for (topic, partition), lag_offsets in sorted(
                            self._compaction_lag_offsets.items()
                        )
                    },
                    "partition_metrics_enabled": self._compaction_partition_metrics_enabled,
                    "avg_lag_offsets": self._compaction_avg_lag_offsets_locked(),
                    "max_lag_offsets": self._compaction_max_lag_offsets_locked(),
                    "last_success_timestamp_seconds": self._compaction_last_success_timestamp_seconds,
                    "pending_current": pending_counts,
                    "oldest_pending_age_seconds": oldest_pending_age,
                    "recoveries_total": dict(
                        sorted(self._compaction_recoveries_total.items())
                    ),
                    "compacted_records_total": self._compaction_compacted_records_total,
                    "input_bytes_total": self._compaction_input_bytes_total,
                    "output_bytes_total": self._compaction_output_bytes_total,
                    "stage_duration_seconds": {
                        f"{stage}:{result}": histogram.snapshot()
                        for (stage, result), histogram in sorted(
                            self._compaction_stage_duration_seconds.items()
                        )
                    },
                    "candidate_entries": self._compaction_candidate_entries.snapshot(),
                    "candidate_records": self._compaction_candidate_records.snapshot(),
                    "candidate_span_offsets": self._compaction_candidate_span_offsets.snapshot(),
                    "index_keys_deleted_total": self._compaction_index_keys_deleted_total,
                },
            }

    def health_snapshot(self) -> dict[str, Any]:
        with self._lock:
            if self._service_kind == "compactor":
                return {
                    "status": self._compactor_status,
                    "service": "leaderless-log-compactor",
                    "compactor_id": self._compactor_id,
                    "host": self._host,
                    "port": self._port,
                    "started_at_ms": self._started_at_ms,
                    "configured_targets": self._compactor_configured_targets,
                    "discovered_targets": self._compactor_discovered_targets,
                    "known_targets": self._compactor_known_targets,
                    "workers": self._compactor_workers,
                    "inflight": self._compactor_inflight,
                    "last_discovery_at_ms": self._compactor_last_discovery_at_ms,
                    "last_loop_started_at_ms": self._compactor_last_loop_started_at_ms,
                    "last_success_at_ms": self._compactor_last_success_at_ms,
                }
            return {
                "status": "ok",
                "broker_id": self._broker_id,
                "host": self._host,
                "port": self._port,
                "started_at_ms": self._started_at_ms,
                "roles": list(self._broker_roles),
            }

    def render_latest(self) -> bytes:
        return json.dumps(
            self.snapshot(),
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")

    def render_prometheus(self) -> bytes:
        with self._lock:
            lines: list[str] = []
            now_ms = _now_ms()
            now_monotonic = time.monotonic()
            pending_counts, oldest_pending_age = self._compaction_pending_snapshot_locked(
                now_ms
            )
            oldest_batch_pending_age = self._batch_oldest_pending_age_seconds_locked(
                now_monotonic
            )

            self._append_gauge(
                lines,
                "leaderless_log_inflight_requests",
                "Current number of in-flight produce requests handled by the broker.",
                {(): self._http_inflight_requests},
            )
            self._append_gauge(
                lines,
                "leaderless_log_http_connections_current",
                "Current number of open HTTP transport connections handled by the broker.",
                {(): self._http_connections_current},
            )
            self._append_gauge(
                lines,
                "leaderless_log_http_connections_peak",
                "Peak number of concurrent HTTP transport connections handled by the broker.",
                {(): self._http_connections_peak},
            )
            self._append_gauge(
                lines,
                "leaderless_log_http_request_queue_size",
                "Configured TCP accept backlog size for the broker HTTP server.",
                {}
                if self._http_request_queue_size is None
                else {(): self._http_request_queue_size},
            )
            self._append_gauge(
                lines,
                "leaderless_log_batch_waiters_current",
                "Current number of buffered batch waiters in the batcher.",
                {(): self._batch_waiters_current},
            )
            self._append_gauge(
                lines,
                "leaderless_log_batch_buffer_payload_bytes",
                "Current uncommitted payload bytes across queued and in-flight flush batches.",
                {(): self._batch_buffered_payload_bytes_current},
            )
            self._append_gauge(
                lines,
                "leaderless_log_batch_queued_payload_bytes_current",
                "Current queued payload bytes still waiting for a flush to start.",
                {(): self._batch_queued_payload_bytes_current},
            )
            self._append_gauge(
                lines,
                "leaderless_log_batch_inflight_flush_bytes_current",
                "Current payload bytes in the batch actively being flushed.",
                {(): self._batch_inflight_flush_bytes_current},
            )
            self._append_gauge(
                lines,
                "leaderless_log_batch_uploading_bytes_current",
                "Current payload bytes actively uploading to S3.",
                {(): self._batch_uploading_bytes_current},
            )
            self._append_gauge(
                lines,
                "leaderless_log_batch_uploaded_commit_queue_bytes_current",
                "Current payload bytes uploaded to S3 and waiting for ordered Oxia commit.",
                {(): self._batch_uploaded_commit_queue_bytes_current},
            )
            self._append_gauge(
                lines,
                "leaderless_log_batch_committing_bytes_current",
                "Current payload bytes in the batch being committed to Oxia metadata.",
                {(): self._batch_committing_bytes_current},
            )
            self._append_gauge(
                lines,
                "leaderless_log_batch_pending_batches_current",
                "Current number of pending batches not yet handed to the underlying writer.",
                {(): self._batch_pending_batches_current},
            )
            self._append_gauge(
                lines,
                "leaderless_log_batch_sealed_batches_current",
                "Current number of sealed pending batches waiting for the flusher.",
                {(): self._batch_sealed_batches_current},
            )
            self._append_gauge(
                lines,
                "leaderless_log_batch_oldest_pending_batch_age_seconds",
                "Age in seconds of the oldest batch still pending in the batcher.",
                {(): oldest_batch_pending_age},
            )
            self._append_gauge(
                lines,
                "leaderless_log_writer_metadata_parallelism",
                "Configured concurrency for per-topic-partition Oxia metadata commits inside one shared WAL.",
                {(): self._writer_metadata_parallelism},
            )
            self._append_gauge(
                lines,
                "leaderless_log_compactor_known_targets",
                "Current number of known compactor targets.",
                {(): self._compactor_known_targets},
            )
            self._append_gauge(
                lines,
                "leaderless_log_compactor_discovered_targets",
                "Current number of discovered compactor targets that were not configured statically.",
                {(): self._compactor_discovered_targets},
            )
            self._append_gauge(
                lines,
                "leaderless_log_compactor_inflight_partitions",
                "Current number of topic-partitions being processed by the compactor service.",
                {(): self._compactor_inflight},
            )
            self._append_gauge(
                lines,
                "leaderless_log_compactor_workers",
                "Configured worker count for the compactor service.",
                {(): self._compactor_workers},
            )
            self._append_gauge(
                lines,
                "leaderless_log_compactor_consecutive_errors",
                "Current number of consecutive compactor attempt errors.",
                {(): self._compactor_consecutive_error_count},
            )
            self._append_gauge(
                lines,
                "leaderless_log_compactions_inflight",
                "Current number of compaction runs inside compact_once.",
                {(): self._compaction_inflight},
            )
            self._append_gauge(
                lines,
                "leaderless_log_compaction_lag_offsets",
                "Offsets between the compaction cursor and partition high watermark.",
                (
                    self._compaction_lag_offsets
                    if self._compaction_partition_metrics_enabled
                    else {}
                ),
                label_names=("topic", "partition"),
            )
            self._append_gauge(
                lines,
                "leaderless_log_compaction_max_lag_offsets",
                "Maximum compaction lag across known topic-partitions.",
                {(): self._compaction_max_lag_offsets_locked()},
            )
            self._append_gauge(
                lines,
                "leaderless_log_compaction_avg_lag_offsets",
                "Average compaction lag across known topic-partitions.",
                {(): self._compaction_avg_lag_offsets_locked()},
            )
            self._append_gauge(
                lines,
                "leaderless_log_compaction_last_success_timestamp_seconds",
                "Unix timestamp of the last successful or recovered compaction.",
                (
                    {}
                    if self._compaction_last_success_timestamp_seconds is None
                    else {(): self._compaction_last_success_timestamp_seconds}
                ),
            )
            self._append_gauge(
                lines,
                "leaderless_log_compaction_pending_current",
                "Current pending compactions grouped by state.",
                {(state,): count for state, count in sorted(pending_counts.items())},
                label_names=("state",),
            )
            self._append_gauge(
                lines,
                "leaderless_log_compaction_oldest_pending_age_seconds",
                "Age in seconds of the oldest pending compaction.",
                {(): oldest_pending_age},
            )
            self._append_gauge(
                lines,
                "leaderless_log_s3_bucket_stored_bytes",
                "Current bytes stored under the configured S3 root prefix.",
                {(): self._s3_bucket_stored_bytes},
            )
            self._append_gauge(
                lines,
                "leaderless_log_s3_bucket_stored_gb",
                "Current decimal GB stored under the configured S3 root prefix.",
                {(): self._s3_bucket_stored_gb_locked()},
            )
            self._append_gauge(
                lines,
                "leaderless_log_s3_bucket_objects",
                "Current object count stored under the configured S3 root prefix.",
                {(): self._s3_bucket_object_count},
            )
            self._append_gauge(
                lines,
                "leaderless_log_s3_estimated_monthly_storage_cost_usd",
                "Estimated monthly S3 Standard storage cost in USD for the current stored bytes.",
                {(): self._s3_estimated_monthly_storage_cost_usd_locked()},
            )
            self._append_gauge(
                lines,
                "leaderless_log_s3_bucket_usage_refresh_timestamp_seconds",
                "Unix timestamp of the last S3 bucket usage refresh.",
                (
                    {}
                    if self._s3_bucket_usage_last_refreshed_at_ms is None
                    else {(): self._s3_bucket_usage_last_refreshed_at_ms / 1000.0}
                ),
            )
            if self._loadtest_info["scenario_name"] is not None:
                self._append_gauge(
                    lines,
                    "leaderless_log_loadtest_scenario_info",
                    "Static loadtest scenario labels exported by brokers started through the local harness.",
                    {
                        (
                            "" if self._loadtest_run_id is None else self._loadtest_run_id,
                            self._loadtest_info["scenario_name"],
                            self._loadtest_info["request_distribution"],
                            self._loadtest_info["routing_policy"],
                            self._loadtest_info["request_grouping_policy"],
                            self._loadtest_info["oxia_mode"],
                            self._loadtest_info["precreate_partitions"],
                            self._loadtest_info["keep_stack_running"],
                        ): 1
                    },
                    label_names=_LOADTEST_INFO_LABEL_NAMES,
                )
            self._append_gauge(
                lines,
                "leaderless_log_loadtest_phase_duration_seconds",
                "Configured duration of each loadtest run phase in seconds.",
                {
                    (phase,): self._loadtest_values[key]
                    for phase, key in _LOADTEST_PHASE_VALUE_KEYS
                    if key in self._loadtest_values
                },
                label_names=("phase",),
            )
            for key, help_text in _LOADTEST_GAUGE_HELP.items():
                value = self._loadtest_values.get(key)
                if value is None:
                    continue
                self._append_gauge(
                    lines,
                    f"leaderless_log_loadtest_{key}",
                    help_text,
                    {(): value},
                )

            self._append_counter(
                lines,
                "leaderless_log_produce_requests_total",
                "Produce requests grouped by coarse result.",
                {
                    ("accepted",): self._http_accepted_produce_requests,
                    ("rejected",): self._http_rejected_produce_requests,
                },
                label_names=("result",),
            )
            self._append_counter(
                lines,
                "leaderless_log_http_connections_total",
                "HTTP transport connections grouped by lifecycle event.",
                {
                    ("accepted",): self._http_connections_accepted_total,
                    ("closed",): self._http_connections_closed_total,
                },
                label_names=("event",),
            )
            self._append_counter(
                lines,
                "leaderless_log_http_transport_errors_total",
                "Low-level broker HTTP transport errors grouped by stage, kind, and exception type.",
                self._http_transport_errors_total,
                label_names=("stage", "error_kind", "error_type"),
            )
            self._append_counter(
                lines,
                "leaderless_log_batch_backpressure_rejections_total",
                "Append attempts rejected because the batch buffer was full.",
                {(): self._batch_backpressure_rejections},
            )
            self._append_counter(
                lines,
                "leaderless_log_batch_append_payload_bytes_enqueued_total",
                "Payload bytes admitted into the batcher before waiting on flush completion.",
                {(): self._batch_append_payload_bytes_enqueued_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_batch_flushes_total",
                "Batch flushes grouped by trigger and result.",
                self._batch_flushes_total,
                label_names=("trigger", "result"),
            )
            self._append_counter(
                lines,
                "leaderless_log_writer_append_shared_calls_total",
                "Shared append calls made by the broker writer.",
                {(): self._writer_append_shared_calls},
            )
            self._append_counter(
                lines,
                "leaderless_log_writer_append_shared_groups_total",
                "Coalesced topic-partition groups submitted to shared append.",
                {(): self._writer_append_shared_groups_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_writer_append_shared_records_total",
                "Records submitted to shared append.",
                {(): self._writer_append_shared_records_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_writer_append_shared_payload_bytes_total",
                "Payload bytes submitted to shared append.",
                {(): self._writer_append_shared_payload_bytes_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_oxia_operations_total",
                "Oxia operations grouped by operation and result.",
                self._oxia_operations,
                label_names=("operation", "result"),
            )
            self._append_counter(
                lines,
                "leaderless_log_s3_operations_total",
                "S3 operations grouped by operation and result.",
                self._s3_operations,
                label_names=("operation", "result"),
            )
            self._append_counter(
                lines,
                "leaderless_log_s3_put_requests_total",
                "Successful and failed S3 PUT attempts observed on the write path.",
                {(): self._s3_put_request_count},
            )
            self._append_counter(
                lines,
                "leaderless_log_s3_put_uploaded_bytes_total",
                "Bytes successfully uploaded through S3 PUT on the write path.",
                {(): self._s3_put_uploaded_bytes},
            )
            self._append_counter(
                lines,
                "leaderless_log_s3_put_failures_total",
                "Failed S3 PUT attempts observed on the write path.",
                {(): self._s3_put_failures},
            )
            self._append_counter(
                lines,
                "leaderless_log_s3_estimated_request_cost_usd_total",
                "Estimated S3 request cost in USD derived from observed S3 operation counts.",
                {(): self._s3_estimated_request_cost_usd_locked()},
            )
            self._append_counter(
                lines,
                "leaderless_log_s3_bucket_usage_refresh_failures_total",
                "Failed attempts to refresh S3 bucket usage via list_objects_v2.",
                {(): self._s3_bucket_usage_refresh_failures_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_compactor_attempts_total",
                "Compactor attempt outcomes grouped by result.",
                {(result,): count for result, count in sorted(self._compactor_attempts_total.items())},
                label_names=("result",),
            )
            self._append_counter(
                lines,
                "leaderless_log_compactor_discovery_scans_total",
                "Periodic discovery scans executed by the compactor service.",
                {(): self._compactor_discovery_scans},
            )
            self._append_counter(
                lines,
                "leaderless_log_compactor_discovery_additions_total",
                "New topic-partitions added to the known target set via discovery.",
                {(): self._compactor_discovery_additions},
            )
            self._append_counter(
                lines,
                "leaderless_log_compactor_claim_attempts_total",
                "Distributed compactor claim attempts grouped by result.",
                {
                    ("acquired",): self._compactor_claim_acquired,
                    ("busy",): self._compactor_claim_busy,
                },
                label_names=("result",),
            )
            self._append_counter(
                lines,
                "leaderless_log_compaction_runs_total",
                "Compaction run outcomes grouped by result.",
                {(result,): count for result, count in sorted(self._compaction_runs_total.items())},
                label_names=("result",),
            )
            self._append_counter(
                lines,
                "leaderless_log_compaction_recoveries_total",
                "Compaction recovery events grouped by kind.",
                {
                    (kind,): count
                    for kind, count in sorted(self._compaction_recoveries_total.items())
                },
                label_names=("kind",),
            )
            self._append_counter(
                lines,
                "leaderless_log_compacted_records_total",
                "Records read and included in compacted blobs.",
                {(): self._compaction_compacted_records_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_compaction_input_bytes_total",
                "Input bytes read from WAL or compacted source blobs during compaction.",
                {(): self._compaction_input_bytes_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_compaction_output_bytes_total",
                "Output bytes encoded into compacted blobs.",
                {(): self._compaction_output_bytes_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_compaction_index_keys_deleted_total",
                "Index keys deleted by compaction cleanup.",
                {(): self._compaction_index_keys_deleted_total},
            )

            self._append_histogram(
                lines,
                "leaderless_log_request_stage_duration_seconds",
                "Broker-side produce request stage duration in seconds.",
                self._http_request_stage_duration_seconds,
                label_names=("stage", "result"),
            )
            self._append_histogram(
                lines,
                "leaderless_log_http_connection_duration_seconds",
                "Lifetime of broker HTTP transport connections in seconds.",
                {(): self._http_connection_duration_seconds},
            )
            self._append_histogram(
                lines,
                "leaderless_log_batch_queue_wait_seconds",
                "Time spent waiting in the batcher before a flush starts.",
                {(): self._batch_queue_wait_seconds},
            )
            self._append_histogram(
                lines,
                "leaderless_log_batch_commit_queue_wait_seconds",
                "Time spent waiting after upload before the ordered Oxia commit starts.",
                {(): self._batch_commit_queue_wait_seconds},
            )
            self._append_histogram(
                lines,
                "leaderless_log_batch_seal_to_flush_start_seconds",
                "Time between sealing a batch and starting its flush.",
                {(): self._batch_seal_to_flush_start_seconds},
            )
            self._append_histogram(
                lines,
                "leaderless_log_batch_groups_per_flush",
                "Coalesced topic-partition groups included in one batch flush.",
                {(): self._batch_groups_per_flush},
            )
            self._append_histogram(
                lines,
                "leaderless_log_batch_waiters_per_flush",
                "Waiting append callers included in one batch flush.",
                {(): self._batch_waiters_per_flush},
            )
            self._append_histogram(
                lines,
                "leaderless_log_batch_append_stage_duration_seconds",
                "Request-side BatchingProducer.append_shared stage duration in seconds.",
                {
                    (stage,): histogram
                    for stage, histogram in sorted(
                        self._batch_append_stage_duration_seconds.items()
                    )
                },
                label_names=("stage",),
            )
            self._append_histogram(
                lines,
                "leaderless_log_partition_initialize_duration_seconds",
                "Partition initialization duration in seconds grouped by result.",
                {
                    (result,): histogram
                    for result, histogram in sorted(
                        self._batch_partition_initialize_duration_seconds.items()
                    )
                },
                label_names=("result",),
            )
            self._append_histogram(
                lines,
                "leaderless_log_partition_initialize_lock_wait_seconds",
                "Time spent waiting for the partition initialization underlying lock.",
                {
                    (result,): histogram
                    for result, histogram in sorted(
                        self._batch_partition_initialize_lock_wait_seconds.items()
                    )
                },
                label_names=("result",),
            )
            self._append_histogram(
                lines,
                "leaderless_log_batch_flush_duration_seconds",
                "Time spent inside one batch flush.",
                {
                    (trigger,): histogram
                    for trigger, histogram in sorted(self._batch_flush_duration_seconds_by_trigger.items())
                },
                label_names=("trigger",),
            )
            self._append_histogram(
                lines,
                "leaderless_log_writer_batch_oxia_write_duration_seconds",
                "Duration from starting Oxia metadata writes for one shared WAL to finishing them.",
                self._writer_batch_oxia_write_duration_seconds,
                label_names=("result",),
            )
            self._append_histogram(
                lines,
                "leaderless_log_writer_stage_duration_seconds",
                "Duration of broker writer stages in seconds.",
                self._writer_stage_duration_seconds,
                label_names=("stage", "result"),
            )
            self._append_histogram(
                lines,
                "leaderless_log_oxia_operation_duration_seconds",
                "Latency of Oxia operations in seconds.",
                self._oxia_operation_duration_seconds_histograms,
                label_names=("operation", "result"),
            )
            self._append_histogram(
                lines,
                "leaderless_log_s3_operation_duration_seconds",
                "Latency of S3 operations in seconds.",
                self._s3_operation_duration_seconds_histograms,
                label_names=("operation", "result"),
            )
            self._append_histogram(
                lines,
                "leaderless_log_compactor_scheduler_pass_duration_seconds",
                "Duration of one compactor scheduler pass.",
                {(): self._compactor_scheduler_pass_duration_seconds},
            )
            self._append_histogram(
                lines,
                "leaderless_log_compactor_discovery_duration_seconds",
                "Duration of one compactor discovery scan.",
                {(): self._compactor_discovery_duration_seconds},
            )
            self._append_histogram(
                lines,
                "leaderless_log_compactor_attempt_duration_seconds",
                "Duration of one compactor attempt grouped by result.",
                {
                    (result,): histogram
                    for result, histogram in sorted(self._compactor_attempt_duration_seconds.items())
                },
                label_names=("result",),
            )
            self._append_histogram(
                lines,
                "leaderless_log_compactor_claim_hold_duration_seconds",
                "Time a distributed compactor claim was held.",
                {(): self._compactor_claim_hold_duration_seconds},
            )
            self._append_histogram(
                lines,
                "leaderless_log_compaction_duration_seconds",
                "End-to-end duration of one compact_once run grouped by result.",
                {
                    (result,): histogram
                    for result, histogram in sorted(self._compaction_duration_seconds.items())
                },
                label_names=("result",),
            )
            self._append_histogram(
                lines,
                "leaderless_log_compaction_stage_duration_seconds",
                "Duration of one compaction stage grouped by stage and result.",
                self._compaction_stage_duration_seconds,
                label_names=("stage", "result"),
            )
            self._append_histogram(
                lines,
                "leaderless_log_compaction_candidate_entries",
                "Number of index entries selected for one compaction candidate.",
                {(): self._compaction_candidate_entries},
            )
            self._append_histogram(
                lines,
                "leaderless_log_compaction_candidate_records",
                "Number of records selected for one compaction candidate.",
                {(): self._compaction_candidate_records},
            )
            self._append_histogram(
                lines,
                "leaderless_log_compaction_candidate_span_offsets",
                "Offset span selected for one compaction candidate.",
                {(): self._compaction_candidate_span_offsets},
            )
            self._append_summary(
                lines,
                "leaderless_log_shared_wal_blob_bytes",
                "Encoded shared WAL blob size in bytes.",
                {(): (self._shared_wal_blob_count, self._shared_wal_blob_bytes_total)},
            )

            self._append_gauge(
                lines,
                "leaderless_log_consume_long_poll_waiters_current",
                "Current number of consume long-poll waiters in flight.",
                {(): self._http_consume_long_poll_waiters_current},
            )
            self._append_counter(
                lines,
                "leaderless_log_consume_requests_total",
                "Consume requests grouped by coarse outcome.",
                {
                    ("ok",): self._http_consume_requests_total
                    - self._http_consume_request_errors_total,
                    ("error",): self._http_consume_request_errors_total,
                },
                label_names=("result",),
            )
            self._append_counter(
                lines,
                "leaderless_log_consume_records_returned_total",
                "Total records returned to consume callers.",
                {(): self._http_consume_records_returned_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_consume_bytes_returned_total",
                "Total payload bytes returned to consume callers.",
                {(): self._http_consume_bytes_returned_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_consume_partition_results_total",
                "Per-partition consume outcomes grouped by outcome label.",
                {
                    (outcome,): count
                    for outcome, count in sorted(
                        self._http_consume_partition_results_total.items()
                    )
                },
                label_names=("outcome",),
            )
            self._append_counter(
                lines,
                "leaderless_log_consume_blob_cache_hits_total",
                "Shared-WAL blob cache hits inside consume requests.",
                {(): self._http_consume_blob_cache_hits_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_consume_blob_cache_misses_total",
                "Shared-WAL blob cache misses inside consume requests.",
                {(): self._http_consume_blob_cache_misses_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_consume_blob_cache_full_object_gets_total",
                "Full-object S3 GETs issued by consume requests for fan-in fetches.",
                {(): self._http_consume_blob_cache_full_object_gets_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_consume_blob_cache_range_gets_total",
                "Range S3 GETs issued by consume requests.",
                {(): self._http_consume_blob_cache_range_gets_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_consume_long_poll_hits_total",
                "Consume long-poll waits that returned with data before the deadline.",
                {(): self._http_consume_long_poll_hits_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_consume_long_poll_timeouts_total",
                "Consume long-poll waits that returned at the deadline without enough data.",
                {(): self._http_consume_long_poll_timeouts_total},
            )
            self._append_counter(
                lines,
                "leaderless_log_consume_backpressure_rejections_total",
                "Consume requests rejected at the inflight semaphore.",
                {(): self._http_consume_backpressure_rejections_total},
            )
            self._append_histogram(
                lines,
                "leaderless_log_consume_request_duration_seconds",
                "End-to-end consume request duration in seconds.",
                {(): self._http_consume_request_duration_seconds},
            )
            self._append_histogram(
                lines,
                "leaderless_log_consume_blob_cache_request_peak_bytes",
                "Per-request blob cache footprint in bytes.",
                {(): self._http_consume_blob_cache_request_peak_bytes},
            )

        return ("\n".join(lines) + "\n").encode("utf-8")

    def observe_http_request(
        self,
        *,
        method: str,
        path: str,
        status: int,
        duration_seconds: float,
    ) -> None:
        del method
        del path
        with self._lock:
            self._http_inbound_requests += 1
            self._http_response_status_counts[str(status)] += 1
            self._http_request_duration_seconds_count += 1
            self._http_request_duration_seconds_total += duration_seconds

    def observe_http_connection_accepted(self) -> None:
        with self._lock:
            self._http_connections_current += 1
            self._http_connections_accepted_total += 1
            if self._http_connections_current > self._http_connections_peak:
                self._http_connections_peak = self._http_connections_current

    def observe_http_connection_closed(self, *, duration_seconds: float) -> None:
        with self._lock:
            if self._http_connections_current > 0:
                self._http_connections_current -= 1
            self._http_connections_closed_total += 1
            self._http_connection_duration_seconds.observe(duration_seconds)

    def observe_http_transport_error(
        self,
        *,
        stage: str,
        error_kind: str,
        error_type: str,
    ) -> None:
        with self._lock:
            self._http_transport_errors_total[(stage, error_kind, error_type)] += 1

    def observe_http_request_stage(
        self,
        *,
        stage: str,
        result: str,
        duration_seconds: float,
    ) -> None:
        with self._lock:
            self._http_request_stage_duration_seconds.setdefault(
                (stage, result),
                _Histogram.create(_OPERATION_DURATION_BUCKETS),
            ).observe(duration_seconds)

    def observe_malformed_request(self) -> None:
        with self._lock:
            self._http_malformed_request_count += 1
            self._http_rejected_produce_requests += 1

    def observe_produce_response(self, *, batches: list[object], results: list[dict[str, object]]) -> None:
        with self._lock:
            for batch in batches:
                topic = str(getattr(batch, "topic"))
                partition = int(getattr(batch, "partition"))
                self._http_topics_seen.add(topic)
                self._http_topic_partitions_seen.add((topic, partition))

            if any(bool(result.get("ok")) for result in results):
                self._http_accepted_produce_requests += 1
            else:
                self._http_rejected_produce_requests += 1

            for batch, result in zip(batches, results):
                if bool(result.get("ok")):
                    records = list(getattr(batch, "records"))
                    self._http_records_accepted += len(records)
                    self._http_request_payload_bytes_accepted += sum(
                        len(record) for record in records
                    )
                    continue
                if result.get("error_type") == "BackPressureRejected":
                    self._http_backpressure_rejected_count += 1

    def observe_batch_enqueue(self, *, group_count: int, payload_bytes: int) -> None:
        with self._lock:
            self._batch_append_calls_enqueued += 1
            self._batch_append_groups_enqueued += group_count
            self._batch_append_payload_bytes_enqueued_total += payload_bytes
            self._batch_buffered_payload_bytes_current += payload_bytes
            if self._batch_buffered_payload_bytes_current > self._batch_buffered_payload_bytes_peak:
                self._batch_buffered_payload_bytes_peak = self._batch_buffered_payload_bytes_current

    def set_batch_buffer_payload_bytes(self, value: int) -> None:
        with self._lock:
            self._batch_buffered_payload_bytes_current = value
            if value > self._batch_buffered_payload_bytes_peak:
                self._batch_buffered_payload_bytes_peak = value

    def set_batch_depth_snapshot(
        self,
        *,
        queued_payload_bytes_current: int,
        inflight_flush_bytes_current: int,
        waiters_current: int,
        pending_batches_current: int,
        sealed_batches_current: int,
        oldest_pending_started_monotonic: float | None,
        uploading_bytes_current: int = 0,
        uploaded_commit_queue_bytes_current: int = 0,
        committing_bytes_current: int = 0,
    ) -> None:
        with self._lock:
            self._batch_queued_payload_bytes_current = queued_payload_bytes_current
            self._batch_inflight_flush_bytes_current = inflight_flush_bytes_current
            self._batch_uploading_bytes_current = uploading_bytes_current
            self._batch_uploaded_commit_queue_bytes_current = (
                uploaded_commit_queue_bytes_current
            )
            self._batch_committing_bytes_current = committing_bytes_current
            self._batch_waiters_current = waiters_current
            self._batch_pending_batches_current = pending_batches_current
            self._batch_sealed_batches_current = sealed_batches_current
            self._batch_oldest_pending_started_monotonic = oldest_pending_started_monotonic
            total_uncommitted = queued_payload_bytes_current + inflight_flush_bytes_current
            self._batch_buffered_payload_bytes_current = total_uncommitted
            if total_uncommitted > self._batch_buffered_payload_bytes_peak:
                self._batch_buffered_payload_bytes_peak = total_uncommitted

    def observe_batch_backpressure_rejection(self) -> None:
        with self._lock:
            self._batch_backpressure_rejections += 1

    def observe_batch_flush(
        self,
        *,
        trigger: str,
        result: str,
        duration_seconds: float,
        waiter_count: int,
        group_count: int,
        record_count: int,
        payload_bytes: int,
    ) -> None:
        with self._lock:
            self._batch_flush_count += 1
            self._batch_flush_count_by_trigger[trigger] += 1
            self._batch_flush_result_counts[result] += 1
            self._batch_flushes_total[(trigger, result)] += 1
            self._batch_flush_duration_seconds.observe(duration_seconds)
            self._batch_flush_duration_seconds_by_trigger.setdefault(
                trigger,
                _Histogram.create(_BATCH_FLUSH_DURATION_BUCKETS),
            ).observe(duration_seconds)
            self._batch_groups_per_flush.observe(group_count)
            self._batch_waiters_per_flush.observe(waiter_count)
            self._batch_records_per_flush_total += record_count
            self._batch_bytes_per_flush_total += payload_bytes
            if result != "success":
                self._batch_flush_failures += 1

    def observe_batch_queue_wait(self, duration_seconds: float) -> None:
        with self._lock:
            self._batch_queue_wait_seconds.observe(duration_seconds)

    def observe_batch_commit_queue_wait(self, duration_seconds: float) -> None:
        with self._lock:
            self._batch_commit_queue_wait_seconds.observe(duration_seconds)

    def observe_batch_seal_to_flush_start(self, duration_seconds: float) -> None:
        with self._lock:
            self._batch_seal_to_flush_start_seconds.observe(duration_seconds)

    def set_batch_waiters_current(self, value: int) -> None:
        with self._lock:
            self._batch_waiters_current = value

    def observe_shared_wal_blob_bytes(self, size_bytes: int) -> None:
        with self._lock:
            self._shared_wal_blob_count += 1
            self._shared_wal_blob_bytes_total += size_bytes

    def observe_writer_append_shared(
        self,
        *,
        group_count: int,
        record_count: int,
        payload_bytes: int,
    ) -> None:
        with self._lock:
            self._writer_append_shared_calls += 1
            self._writer_append_shared_groups_total += group_count
            self._writer_append_shared_records_total += record_count
            self._writer_append_shared_payload_bytes_total += payload_bytes

    def observe_writer_stage(
        self,
        *,
        stage: str,
        result: str,
        duration_seconds: float,
    ) -> None:
        with self._lock:
            self._writer_stage_duration_seconds.setdefault(
                (stage, result),
                _Histogram.create(_OPERATION_DURATION_BUCKETS),
            ).observe(duration_seconds)

    def observe_writer_batch_oxia_write(
        self,
        *,
        result: str,
        duration_seconds: float,
    ) -> None:
        with self._lock:
            self._writer_batch_oxia_write_duration_seconds.setdefault(
                (result,),
                _Histogram.create(_OPERATION_DURATION_BUCKETS),
            ).observe(duration_seconds)

    def configure_writer_metadata_parallelism(self, value: int) -> None:
        with self._lock:
            self._writer_metadata_parallelism = int(value)

    def observe_batch_append_stage(
        self,
        *,
        stage: str,
        duration_seconds: float,
    ) -> None:
        with self._lock:
            self._batch_append_stage_duration_seconds.setdefault(
                stage,
                _Histogram.create(_OPERATION_DURATION_BUCKETS),
            ).observe(duration_seconds)

    def observe_partition_initialization(
        self,
        *,
        result: str,
        duration_seconds: float | None = None,
        lock_wait_seconds: float | None = None,
    ) -> None:
        with self._lock:
            self._batch_partition_initialize_attempts += 1
            if duration_seconds is not None:
                self._batch_partition_initialize_duration_seconds.setdefault(
                    result,
                    _Histogram.create(_OPERATION_DURATION_BUCKETS),
                ).observe(duration_seconds)
            if lock_wait_seconds is not None:
                self._batch_partition_initialize_lock_wait_seconds.setdefault(
                    result,
                    _Histogram.create(_OPERATION_DURATION_BUCKETS),
                ).observe(lock_wait_seconds)
            if result == "cached":
                self._batch_partition_initialize_cache_hits += 1
                return
            self._batch_partition_initialize_cache_misses += 1
            if result == "success":
                self._batch_partition_initialize_successes += 1
                return
            if result == "error":
                self._batch_partition_initialize_failures += 1
                return
            raise ValueError(f"unknown partition initialization result: {result}")

    def inc_inflight_requests(self) -> None:
        with self._lock:
            self._http_inflight_requests += 1

    def dec_inflight_requests(self) -> None:
        with self._lock:
            self._http_inflight_requests -= 1

    def observe_consume_request(
        self,
        *,
        duration_seconds: float,
        response: dict[str, Any],
    ) -> None:
        results = response.get("results", []) if isinstance(response, dict) else []
        records_returned = 0
        bytes_returned = 0
        per_outcome: dict[str, int] = {}
        any_error = False
        for result in results:
            if not isinstance(result, dict):
                continue
            ok = bool(result.get("ok"))
            if ok:
                records = result.get("records") or []
                records_returned += len(records)
                for record in records:
                    if not isinstance(record, dict):
                        continue
                    payload = record.get("payload")
                    if isinstance(payload, str):
                        bytes_returned += len(payload.encode("utf-8"))
                        continue
                    encoded = record.get("base64")
                    if isinstance(encoded, str):
                        bytes_returned += (len(encoded) * 3) // 4
                if not records:
                    per_outcome["empty_tail"] = per_outcome.get("empty_tail", 0) + 1
                else:
                    per_outcome["ok"] = per_outcome.get("ok", 0) + 1
            else:
                any_error = True
                error_type = str(result.get("error_type") or "Unknown")
                key = f"error_{error_type}"
                per_outcome[key] = per_outcome.get(key, 0) + 1
        with self._lock:
            self._http_consume_requests_total += 1
            if any_error:
                self._http_consume_request_errors_total += 1
            self._http_consume_records_returned_total += records_returned
            self._http_consume_bytes_returned_total += bytes_returned
            self._http_consume_request_duration_seconds.observe(duration_seconds)
            for outcome, count in per_outcome.items():
                self._http_consume_partition_results_total[outcome] += count

    def observe_consume_blob_fetches(
        self,
        *,
        blob_cache_hits: int,
        blob_cache_misses: int,
        full_object_gets: int,
        range_gets: int,
        request_peak_bytes: int,
    ) -> None:
        with self._lock:
            self._http_consume_blob_cache_hits_total += blob_cache_hits
            self._http_consume_blob_cache_misses_total += blob_cache_misses
            self._http_consume_blob_cache_full_object_gets_total += full_object_gets
            self._http_consume_blob_cache_range_gets_total += range_gets
            self._http_consume_blob_cache_request_peak_bytes.observe(
                float(request_peak_bytes)
            )

    def inc_consume_long_poll_waiter(self) -> None:
        with self._lock:
            self._http_consume_long_poll_waiters_current += 1

    def dec_consume_long_poll_waiter(self) -> None:
        with self._lock:
            if self._http_consume_long_poll_waiters_current > 0:
                self._http_consume_long_poll_waiters_current -= 1

    def observe_consume_long_poll_hit(self) -> None:
        with self._lock:
            self._http_consume_long_poll_hits_total += 1

    def observe_consume_long_poll_timeout(self) -> None:
        with self._lock:
            self._http_consume_long_poll_timeouts_total += 1

    def observe_consume_backpressure_rejection(self) -> None:
        with self._lock:
            self._http_consume_backpressure_rejections_total += 1

    def observe_oxia_operation(
        self,
        *,
        operation: str,
        result: str,
        duration_seconds: float,
    ) -> None:
        with self._lock:
            self._oxia_operations[(operation, result)] += 1
            self._oxia_operation_duration_seconds_total[(operation, result)] += duration_seconds
            self._oxia_operation_duration_seconds_histograms.setdefault(
                (operation, result),
                _Histogram.create(_OPERATION_DURATION_BUCKETS),
            ).observe(duration_seconds)

    def observe_oxia_client_error(self, error_type: str) -> None:
        with self._lock:
            self._oxia_client_errors_by_type[error_type] += 1

    def observe_offsets_assigned(self, count: int) -> None:
        with self._lock:
            self._oxia_offsets_assigned += count

    def observe_offset_range_committed(self) -> None:
        with self._lock:
            self._oxia_offset_ranges_committed += 1

    def observe_index_entry_written(self) -> None:
        with self._lock:
            self._oxia_index_entries_written += 1

    def observe_meta_control_read(self) -> None:
        with self._lock:
            self._oxia_meta_control_reads += 1

    def observe_meta_control_cas_attempt(self) -> None:
        with self._lock:
            self._oxia_meta_control_cas_attempts += 1

    def observe_meta_control_cas_success(self) -> None:
        with self._lock:
            self._oxia_meta_control_cas_successes += 1

    def observe_meta_control_cas_conflict(self) -> None:
        with self._lock:
            self._oxia_meta_control_cas_conflicts += 1

    def observe_pending_append_recovery(self) -> None:
        with self._lock:
            self._oxia_pending_append_recoveries += 1

    def observe_pending_append_materialization(self) -> None:
        with self._lock:
            self._oxia_pending_append_materializations += 1

    def observe_s3_operation(
        self,
        *,
        operation: str,
        result: str,
        duration_seconds: float,
        size_bytes: int | None = None,
    ) -> None:
        with self._lock:
            self._s3_operations[(operation, result)] += 1
            self._s3_operation_duration_seconds_total[(operation, result)] += duration_seconds
            self._s3_operation_duration_seconds_histograms.setdefault(
                (operation, result),
                _Histogram.create(_OPERATION_DURATION_BUCKETS),
            ).observe(duration_seconds)
            if operation != "put":
                return
            self._s3_put_request_count += 1
            self._s3_put_latency_seconds_total += duration_seconds
            if result == "success" and size_bytes is not None:
                self._s3_put_uploaded_bytes += size_bytes
            elif result != "success":
                self._s3_put_failures += 1

    def set_compactor_status(self, status: str) -> None:
        with self._lock:
            self._compactor_status = status

    def set_compactor_target_counts(
        self,
        *,
        configured_targets: int,
        discovered_targets: int,
        known_targets: int,
    ) -> None:
        with self._lock:
            self._compactor_configured_targets = configured_targets
            self._compactor_discovered_targets = discovered_targets
            self._compactor_known_targets = known_targets

    def set_compactor_inflight(self, value: int) -> None:
        with self._lock:
            self._compactor_inflight = value

    def observe_compactor_scheduler_pass(
        self,
        *,
        started_at_ms: int,
        duration_seconds: float,
    ) -> None:
        with self._lock:
            self._compactor_last_loop_started_at_ms = started_at_ms
            self._compactor_scheduler_loop_count += 1
            self._compactor_scheduler_pass_duration_seconds.observe(duration_seconds)

    def observe_compactor_discovery(
        self,
        *,
        discovered_at_ms: int,
        duration_seconds: float,
        additions: int,
    ) -> None:
        with self._lock:
            self._compactor_last_discovery_at_ms = discovered_at_ms
            self._compactor_discovery_scans += 1
            self._compactor_discovery_additions += additions
            self._compactor_discovery_duration_seconds.observe(duration_seconds)

    def observe_compactor_attempt(
        self,
        *,
        result: str,
        duration_seconds: float,
        claim_attempted: bool,
        claim_acquired: bool,
        claim_hold_duration_seconds: float | None = None,
    ) -> None:
        with self._lock:
            self._compactor_attempts_total[result] += 1
            self._compactor_attempt_duration_seconds.setdefault(
                result,
                _Histogram.create(_OPERATION_DURATION_BUCKETS),
            ).observe(duration_seconds)
            if claim_attempted:
                self._compactor_claim_attempts += 1
            if claim_acquired:
                self._compactor_claim_acquired += 1
            elif claim_attempted:
                self._compactor_claim_busy += 1
            if claim_hold_duration_seconds is not None:
                self._compactor_claim_hold_duration_seconds.observe(
                    claim_hold_duration_seconds
                )
            if result in {"success", "recovered", "no_candidate", "claim_busy"}:
                if result in {"success", "recovered"}:
                    self._compactor_last_success_at_ms = _now_ms()
                self._compactor_consecutive_error_count = 0
                if self._compactor_status != "stopping":
                    self._compactor_status = "ok"
                return
            if result == "error":
                self._compactor_consecutive_error_count += 1
                if self._compactor_status != "stopping" and self._compactor_consecutive_error_count >= 3:
                    self._compactor_status = "degraded"

    def inc_compaction_inflight(self) -> None:
        with self._lock:
            self._compaction_inflight += 1

    def dec_compaction_inflight(self) -> None:
        with self._lock:
            self._compaction_inflight = max(0, self._compaction_inflight - 1)

    def observe_compaction_run(self, *, result: str, duration_seconds: float) -> None:
        with self._lock:
            self._compaction_runs_total[result] += 1
            self._compaction_duration_seconds.setdefault(
                result,
                _Histogram.create(_OPERATION_DURATION_BUCKETS),
            ).observe(duration_seconds)
            if result in {"success", "recovered"}:
                self._compaction_last_success_timestamp_seconds = time.time()

    def set_compaction_lag(
        self,
        *,
        topic: str,
        partition: int,
        lag_offsets: int,
    ) -> None:
        with self._lock:
            self._compaction_lag_offsets[(topic, partition)] = max(0, int(lag_offsets))

    def set_compaction_pending_state(
        self,
        *,
        topic: str,
        partition: int,
        state: str | None,
        created_at_ms: int | None = None,
    ) -> None:
        with self._lock:
            key = (topic, partition)
            if state is None:
                self._compaction_pending_by_partition.pop(key, None)
                return
            self._compaction_pending_by_partition[key] = (
                state,
                _now_ms() if created_at_ms is None else int(created_at_ms),
            )

    def observe_compaction_recovery(self, *, kind: str) -> None:
        with self._lock:
            self._compaction_recoveries_total[kind] += 1

    def observe_compaction_input_bytes(self, size_bytes: int) -> None:
        with self._lock:
            self._compaction_input_bytes_total += size_bytes

    def observe_compaction_blob(
        self,
        *,
        record_count: int,
        output_bytes: int,
    ) -> None:
        with self._lock:
            self._compaction_compacted_records_total += record_count
            self._compaction_output_bytes_total += output_bytes

    def observe_compaction_stage(
        self,
        *,
        stage: str,
        result: str,
        duration_seconds: float,
    ) -> None:
        with self._lock:
            self._compaction_stage_duration_seconds.setdefault(
                (stage, result),
                _Histogram.create(_OPERATION_DURATION_BUCKETS),
            ).observe(duration_seconds)

    def observe_compaction_candidate(
        self,
        *,
        entry_count: int,
        record_count: int,
        span_offsets: int,
    ) -> None:
        with self._lock:
            self._compaction_candidate_entries.observe(entry_count)
            self._compaction_candidate_records.observe(record_count)
            self._compaction_candidate_span_offsets.observe(span_offsets)

    def observe_compaction_index_keys_deleted(self, count: int) -> None:
        with self._lock:
            self._compaction_index_keys_deleted_total += max(0, count)

    @staticmethod
    def _snapshot_operations(values: dict[tuple[str, str], int]) -> dict[str, dict[str, int]]:
        snapshot: dict[str, dict[str, int]] = {}
        for (operation, result), count in sorted(values.items()):
            snapshot.setdefault(operation, {})[result] = count
        return snapshot

    @staticmethod
    def _snapshot_durations(
        values: dict[tuple[str, str], float]
    ) -> dict[str, dict[str, float]]:
        snapshot: dict[str, dict[str, float]] = {}
        for (operation, result), total in sorted(values.items()):
            snapshot.setdefault(operation, {})[result] = total
        return snapshot

    def _compaction_max_lag_offsets_locked(self) -> int:
        if not self._compaction_lag_offsets:
            return 0
        return max(self._compaction_lag_offsets.values())

    def _compaction_avg_lag_offsets_locked(self) -> float:
        if not self._compaction_lag_offsets:
            return 0.0
        return sum(self._compaction_lag_offsets.values()) / len(
            self._compaction_lag_offsets
        )

    def _compaction_pending_snapshot_locked(
        self,
        now_ms: int,
    ) -> tuple[dict[str, int], float]:
        counts = {state: 0 for state in _COMPACTION_PENDING_STATES}
        if not self._compaction_pending_by_partition:
            return counts, 0.0

        oldest_created_at_ms: int | None = None
        for state, created_at_ms in self._compaction_pending_by_partition.values():
            counts[state] = counts.get(state, 0) + 1
            if oldest_created_at_ms is None or created_at_ms < oldest_created_at_ms:
                oldest_created_at_ms = created_at_ms

        if oldest_created_at_ms is None:
            return counts, 0.0
        return counts, max(0.0, (now_ms - oldest_created_at_ms) / 1000.0)

    def _loadtest_snapshot_locked(self) -> dict[str, Any]:
        return {
            "enabled": self._loadtest_info["scenario_name"] is not None,
            "run_id": self._loadtest_run_id,
            "scenario_name": self._loadtest_info["scenario_name"],
            "request_distribution": self._loadtest_info["request_distribution"],
            "routing_policy": self._loadtest_info["routing_policy"],
            "request_grouping_policy": self._loadtest_info["request_grouping_policy"],
            "oxia_mode": self._loadtest_info["oxia_mode"],
            "precreate_partitions": self._loadtest_info["precreate_partitions"],
            "keep_stack_running": self._loadtest_info["keep_stack_running"],
            "values": dict(sorted(self._loadtest_values.items())),
        }

    def _batch_oldest_pending_age_seconds_locked(self, now_monotonic: float) -> float:
        if self._batch_oldest_pending_started_monotonic is None:
            return 0.0
        return max(0.0, now_monotonic - self._batch_oldest_pending_started_monotonic)

    @staticmethod
    def _append_counter(
        lines: list[str],
        name: str,
        help_text: str,
        values: dict[tuple[Any, ...], int | float],
        *,
        label_names: tuple[str, ...] = (),
    ) -> None:
        lines.append(f"# HELP {name} {_escape_help(help_text)}")
        lines.append(f"# TYPE {name} counter")
        for label_values, value in sorted(values.items()):
            if value == 0:
                continue
            lines.append(
                f"{name}{LeaderlessLogMetrics._label_suffix(label_names, label_values)} {_format_number(value)}"
            )

    @staticmethod
    def _append_gauge(
        lines: list[str],
        name: str,
        help_text: str,
        values: dict[tuple[Any, ...], int | float],
        *,
        label_names: tuple[str, ...] = (),
    ) -> None:
        lines.append(f"# HELP {name} {_escape_help(help_text)}")
        lines.append(f"# TYPE {name} gauge")
        for label_values, value in sorted(values.items()):
            lines.append(
                f"{name}{LeaderlessLogMetrics._label_suffix(label_names, label_values)} {_format_number(value)}"
            )

    @staticmethod
    def _append_summary(
        lines: list[str],
        name: str,
        help_text: str,
        values: dict[tuple[Any, ...], tuple[int, float]],
        *,
        label_names: tuple[str, ...] = (),
    ) -> None:
        lines.append(f"# HELP {name} {_escape_help(help_text)}")
        lines.append(f"# TYPE {name} summary")
        for label_values, (count, total) in sorted(values.items()):
            lines.append(
                f"{name}_sum{LeaderlessLogMetrics._label_suffix(label_names, label_values)} {_format_number(total)}"
            )
            lines.append(
                f"{name}_count{LeaderlessLogMetrics._label_suffix(label_names, label_values)} {count}"
            )

    @staticmethod
    def _append_histogram(
        lines: list[str],
        name: str,
        help_text: str,
        values: dict[tuple[Any, ...], _Histogram],
        *,
        label_names: tuple[str, ...] = (),
    ) -> None:
        lines.append(f"# HELP {name} {_escape_help(help_text)}")
        lines.append(f"# TYPE {name} histogram")
        for label_values, histogram in sorted(values.items()):
            for bound, bucket_count in zip(histogram.bucket_bounds, histogram.bucket_counts):
                suffix = LeaderlessLogMetrics._label_suffix(
                    label_names,
                    label_values,
                    extra=(("le", str(bound)),),
                )
                lines.append(f"{name}_bucket{suffix} {bucket_count}")
            inf_suffix = LeaderlessLogMetrics._label_suffix(
                label_names,
                label_values,
                extra=(("le", "+Inf"),),
            )
            lines.append(f"{name}_bucket{inf_suffix} {histogram.count}")
            lines.append(
                f"{name}_sum{LeaderlessLogMetrics._label_suffix(label_names, label_values)} {_format_number(histogram.total)}"
            )
            lines.append(
                f"{name}_count{LeaderlessLogMetrics._label_suffix(label_names, label_values)} {histogram.count}"
            )

    @staticmethod
    def _label_suffix(
        label_names: tuple[str, ...],
        label_values: tuple[Any, ...],
        *,
        extra: tuple[tuple[str, str], ...] = (),
    ) -> str:
        rendered = [
            f'{label_name}="{_escape_label_value(str(label_value))}"'
            for label_name, label_value in zip(label_names, label_values)
        ]
        rendered.extend(
            f'{label_name}="{_escape_label_value(label_value)}"'
            for label_name, label_value in extra
        )
        if not rendered:
            return ""
        return "{" + ",".join(rendered) + "}"


__all__ = ["LeaderlessLogMetrics"]
