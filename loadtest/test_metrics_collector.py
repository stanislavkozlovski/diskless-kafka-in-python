from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from loadtest.metrics_collector import (
    CLIENT_30S_FILENAME,
    CLIENT_SUMMARY_FILENAME,
    KERNEL_NETSTAT_FILENAME,
    METRICS_30S_FILENAME,
    QUARANTINE_EVENTS_FILENAME,
    REMAP_EVENTS_FILENAME,
    SUMMARY_FILENAME,
    _collect_linux_host_metrics,
    collect_sample,
    read_metrics_samples,
    write_summary,
)
from loadtest.precreate import PARTITION_MANIFEST_FILENAME
from loadtest.orchestrate import prepare_stack_resources
from loadtest.ports import release_port_reservations
from loadtest.scenario import LoadTestScenario


def _scenario_config(**overrides: object) -> dict[str, object]:
    config: dict[str, object] = {
        "scenario_name": "collector-dev",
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


def _broker_metrics(
    *,
    inbound: int,
    accepted: int,
    payload_bytes: int,
    offsets_assigned: int,
    s3_bytes: int,
    batch_oxia_write_seconds: float | None = None,
    request_cost_usd: float = 0.0,
    bucket_stored_bytes: int = 0,
    bucket_stored_gb: float = 0.0,
    bucket_object_count: int = 0,
    monthly_storage_cost_usd: float = 0.0,
) -> dict[str, object]:
    resolved_batch_oxia_write_seconds = (
        float(accepted)
        if batch_oxia_write_seconds is None
        else batch_oxia_write_seconds
    )
    return {
        "http": {
            "inbound_requests": inbound,
            "accepted_produce_requests": accepted,
            "rejected_produce_requests": 0,
            "backpressure_rejected_count": 0,
            "records_accepted": accepted * 4,
            "request_payload_bytes_accepted": payload_bytes,
            "request_stage_duration_seconds": {
                "append_shared:success": {
                    "count": accepted,
                    "total": float(accepted),
                    "buckets": {},
                }
            },
        },
        "batching": {
            "append_stage_duration_seconds": {
                "future_wait": {
                    "count": accepted,
                    "total": float(accepted),
                    "buckets": {},
                }
            },
            "partition_initialize_duration_seconds": {
                "cached": {
                    "count": accepted,
                    "total": float(accepted),
                    "buckets": {},
                }
            },
            "partition_initialize_lock_wait_seconds": {
                "cached": {
                    "count": accepted,
                    "total": float(accepted),
                    "buckets": {},
                }
            },
        },
        "oxia": {
            "offsets_assigned": offsets_assigned,
            "offset_ranges_committed": accepted,
            "index_entries_written": accepted,
        },
        "s3": {
            "put_request_count": accepted,
            "put_uploaded_bytes": s3_bytes,
            "billing": {
                "estimated_request_cost_usd": request_cost_usd,
                "bucket_stored_bytes": bucket_stored_bytes,
                "bucket_stored_gb": bucket_stored_gb,
                "bucket_object_count": bucket_object_count,
                "estimated_monthly_storage_cost_usd": monthly_storage_cost_usd,
            },
        },
        "writer": {
            "append_shared_calls": accepted,
            "append_shared_groups_total": accepted,
            "append_shared_records_total": offsets_assigned,
            "append_shared_payload_bytes_total": payload_bytes,
            "batch_oxia_write_duration_seconds": {
                "success": {
                    "count": accepted,
                    "total": resolved_batch_oxia_write_seconds,
                    "buckets": {},
                }
            },
        },
    }


class MetricsCollectorTest(unittest.TestCase):
    def test_collect_linux_host_metrics_reports_dirty_and_vmstat_fields(self) -> None:
        previous_host = {
            "raw": {
                "cpu_total_ticks": 900,
                "cpu_idle_ticks": 760,
                "disk_write_bytes_total": 2000,
                "network_rx_bytes_total": 3000,
                "network_tx_bytes_total": 4000,
            }
        }

        with (
            mock.patch(
                "loadtest.metrics_collector.Path.read_text",
                return_value="cpu 100 0 50 800 20 0 0 0 0 0\n",
            ),
            mock.patch(
                "loadtest.metrics_collector._read_linux_meminfo",
                return_value={
                    "MemTotal": 4096,
                    "MemAvailable": 1024,
                    "Dirty": 256,
                    "Writeback": 128,
                    "WritebackTmp": 64,
                },
            ),
            mock.patch(
                "loadtest.metrics_collector._read_linux_vmstat",
                return_value={
                    "nr_dirty": 11,
                    "nr_writeback": 12,
                    "nr_writeback_temp": 13,
                    "nr_dirtied": 14,
                    "nr_written": 15,
                    "nr_dirty_threshold": 16,
                    "nr_dirty_background_threshold": 17,
                },
            ),
            mock.patch(
                "loadtest.metrics_collector._read_linux_disk_write_bytes_total",
                return_value=5000,
            ),
            mock.patch(
                "loadtest.metrics_collector._read_linux_network_totals",
                return_value=(9000, 10000),
            ),
        ):
            host, warnings = _collect_linux_host_metrics(previous_host, 10.0)

        self.assertEqual([], warnings)
        self.assertEqual("linux", host["platform"])
        self.assertAlmostEqual((70 - 60) / 70 * 100.0, host["cpu_percent"])
        self.assertEqual(4096, host["memory_total_bytes"])
        self.assertEqual(1024, host["memory_available_bytes"])
        self.assertEqual(3072, host["memory_used_bytes"])
        self.assertEqual(256, host["memory_dirty_bytes"])
        self.assertEqual(128, host["memory_writeback_bytes"])
        self.assertEqual(64, host["memory_writeback_tmp_bytes"])
        self.assertEqual(11, host["vmstat_nr_dirty"])
        self.assertEqual(12, host["vmstat_nr_writeback"])
        self.assertEqual(13, host["vmstat_nr_writeback_temp"])
        self.assertEqual(14, host["vmstat_nr_dirtied"])
        self.assertEqual(15, host["vmstat_nr_written"])
        self.assertEqual(16, host["vmstat_nr_dirty_threshold"])
        self.assertEqual(17, host["vmstat_nr_dirty_background_threshold"])
        self.assertEqual(5000, host["disk_write_bytes_total"])
        self.assertEqual(300.0, host["disk_write_bytes_per_sec"])
        self.assertEqual(9000, host["network_rx_bytes_total"])
        self.assertEqual(10000, host["network_tx_bytes_total"])
        self.assertEqual(600.0, host["network_rx_bytes_per_sec"])
        self.assertEqual(600.0, host["network_tx_bytes_per_sec"])

    def test_collect_sample_and_summary_write_artifacts(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T130000Z-collector-dev",
            )
            try:
                process_payload = [
                    {
                        "name": "broker-000",
                        "pid": 111,
                        "running": True,
                        "started_at_ms": 1000,
                        "log_path": str(resources.run_dir / "logs" / "broker-000.log"),
                    },
                    {
                        "name": "broker-001",
                        "pid": 112,
                        "running": True,
                        "started_at_ms": 1010,
                        "log_path": str(resources.run_dir / "logs" / "broker-001.log"),
                    },
                    {
                        "name": "oxia-coordinator",
                        "pid": 211,
                        "running": True,
                        "started_at_ms": 900,
                        "log_path": str(resources.run_dir / "logs" / "oxia-coordinator.log"),
                    },
                ]
                (resources.run_dir / "processes.json").write_text(
                    json.dumps(process_payload, indent=2, sort_keys=True) + "\n",
                    encoding="utf-8",
                )
                (resources.run_dir / CLIENT_SUMMARY_FILENAME).write_text(
                    json.dumps(
                        {
                            "totals": {
                                "connect_error_count": 3,
                                "timeout_count": 2,
                                "remap_event_count": 5,
                                "unroutable_partition_count": 7,
                                "successful_records": 48,
                                "successful_bytes": 12288,
                            }
                        },
                        indent=2,
                        sort_keys=True,
                    )
                    + "\n",
                    encoding="utf-8",
                )
                (resources.run_dir / CLIENT_30S_FILENAME).write_text(
                    json.dumps(
                        {
                            "counts": {
                                "successful_records": 48,
                            },
                            "phase": "steady",
                        },
                        sort_keys=True,
                    )
                    + "\n",
                    encoding="utf-8",
                )
                (resources.run_dir / PARTITION_MANIFEST_FILENAME).write_text("{}\n", encoding="utf-8")
                (resources.run_dir / REMAP_EVENTS_FILENAME).write_text("", encoding="utf-8")

                metrics_by_url_round_1 = {
                    broker.health_url().replace("/health", "/metrics"): payload
                    for broker, payload in zip(
                        resources.brokers,
                        (
                            _broker_metrics(
                                inbound=3,
                                accepted=2,
                                payload_bytes=2048,
                                offsets_assigned=8,
                                s3_bytes=2304,
                                request_cost_usd=0.10,
                                bucket_stored_bytes=5_000,
                                bucket_stored_gb=0.000005,
                                bucket_object_count=11,
                                monthly_storage_cost_usd=0.20,
                            ),
                            _broker_metrics(
                                inbound=4,
                                accepted=3,
                                payload_bytes=3072,
                                offsets_assigned=12,
                                s3_bytes=3456,
                                request_cost_usd=0.15,
                                bucket_stored_bytes=6_000,
                                bucket_stored_gb=0.000006,
                                bucket_object_count=12,
                                monthly_storage_cost_usd=0.25,
                            ),
                        ),
                    )
                }
                metrics_by_url_round_2 = {
                    broker.health_url().replace("/health", "/metrics"): payload
                    for broker, payload in zip(
                        resources.brokers,
                        (
                            _broker_metrics(
                                inbound=8,
                                accepted=5,
                                payload_bytes=5120,
                                offsets_assigned=20,
                                s3_bytes=5760,
                                request_cost_usd=0.30,
                                bucket_stored_bytes=8_000,
                                bucket_stored_gb=0.000008,
                                bucket_object_count=13,
                                monthly_storage_cost_usd=0.35,
                            ),
                            _broker_metrics(
                                inbound=10,
                                accepted=7,
                                payload_bytes=7168,
                                offsets_assigned=28,
                                s3_bytes=8064,
                                request_cost_usd=0.45,
                                bucket_stored_bytes=9_000,
                                bucket_stored_gb=0.000009,
                                bucket_object_count=14,
                                monthly_storage_cost_usd=0.40,
                            ),
                        ),
                    )
                }

                def process_sampler(_: object) -> tuple[list[dict[str, object]], list[str]]:
                    return (
                        [
                            {
                                "name": "broker-000",
                                "pid": 111,
                                "running": True,
                                "kind": "broker",
                                "cpu_percent": 2.5,
                                "rss_kib": 12000,
                            },
                            {
                                "name": "broker-001",
                                "pid": 112,
                                "running": True,
                                "kind": "broker",
                                "cpu_percent": 3.5,
                                "rss_kib": 12500,
                            },
                            {
                                "name": "oxia-coordinator",
                                "pid": 211,
                                "running": True,
                                "kind": "oxia",
                                "cpu_percent": 1.0,
                                "rss_kib": 9000,
                            },
                        ],
                        [],
                    )

                def host_sampler(
                    previous_host: object,
                    interval_seconds: float | None,
                ) -> tuple[dict[str, object], list[str]]:
                    base = {
                        "platform": "test",
                        "cpu_percent": 12.5,
                        "memory_total_bytes": 1024,
                        "memory_available_bytes": 256,
                        "memory_used_bytes": 768,
                        "disk_write_bytes_total": 1000,
                        "disk_write_bytes_per_sec": None,
                        "network_rx_bytes_total": 2000,
                        "network_tx_bytes_total": 3000,
                        "network_rx_bytes_per_sec": None,
                        "network_tx_bytes_per_sec": None,
                        "raw": {
                            "disk_write_bytes_total": 1000,
                            "network_rx_bytes_total": 2000,
                            "network_tx_bytes_total": 3000,
                        },
                    }
                    if previous_host is not None and interval_seconds:
                        base["disk_write_bytes_total"] = 1600
                        base["network_rx_bytes_total"] = 2600
                        base["network_tx_bytes_total"] = 3600
                        base["disk_write_bytes_per_sec"] = 60.0
                        base["network_rx_bytes_per_sec"] = 60.0
                        base["network_tx_bytes_per_sec"] = 60.0
                        base["raw"] = {
                            "disk_write_bytes_total": 1600,
                            "network_rx_bytes_total": 2600,
                            "network_tx_bytes_total": 3600,
                        }
                    return base, []

                sample_1 = collect_sample(
                    resources.run_dir,
                    previous_sample=None,
                    sample_index=1,
                    http_get_json=metrics_by_url_round_1.__getitem__,
                    process_sampler=process_sampler,
                    host_sampler=host_sampler,
                )
                sample_2 = collect_sample(
                    resources.run_dir,
                    previous_sample=sample_1,
                    sample_index=2,
                    http_get_json=metrics_by_url_round_2.__getitem__,
                    process_sampler=process_sampler,
                    host_sampler=host_sampler,
                )

                metrics_path = resources.run_dir / METRICS_30S_FILENAME
                metrics_path.write_text(
                    json.dumps(sample_1, sort_keys=True) + "\n"
                    + json.dumps(sample_2, sort_keys=True)
                    + "\n",
                    encoding="utf-8",
                )
                (
                    resources.run_dir / "logs" / "broker-000-batch-flush-trace.jsonl"
                ).write_text("{}\n", encoding="utf-8")
                (
                    resources.run_dir / "logs" / "broker-000-http-transport-trace.jsonl"
                ).write_text("{}\n", encoding="utf-8")
                (
                    resources.run_dir / "logs" / "broker-quarantine-events.jsonl"
                ).write_text("{}\n", encoding="utf-8")
                (resources.run_dir / "logs" / KERNEL_NETSTAT_FILENAME).write_text(
                    json.dumps(
                        {
                            "sampled_at_ms": 1,
                            "counters": {
                                "TcpExt": {"ListenDrops": 10, "ListenOverflows": 7},
                                "Tcp": {"OutRsts": 3},
                            },
                        },
                        sort_keys=True,
                    )
                    + "\n"
                    + json.dumps(
                        {
                            "sampled_at_ms": 2,
                            "counters": {
                                "TcpExt": {"ListenDrops": 14, "ListenOverflows": 8},
                                "Tcp": {"OutRsts": 9},
                            },
                        },
                        sort_keys=True,
                    )
                    + "\n",
                    encoding="utf-8",
                )

                summary = write_summary(resources.run_dir)
                reloaded_samples = read_metrics_samples(resources.run_dir)

                self.assertEqual(2, len(reloaded_samples))
                self.assertEqual(5, sample_1["totals"]["broker_http_accepted_produce_requests"])
                self.assertEqual(20, sample_1["totals"]["broker_http_records_accepted"])
                self.assertEqual(5, sample_1["totals"]["broker_writer_append_shared_calls"])
                self.assertEqual(20, sample_1["totals"]["broker_writer_append_shared_records_total"])
                self.assertEqual(
                    5,
                    sample_1["totals"]["broker_writer_batch_oxia_write_success_count"],
                )
                self.assertEqual(
                    5.0,
                    sample_1["totals"][
                        "broker_writer_batch_oxia_write_success_duration_seconds_total"
                    ],
                )
                self.assertAlmostEqual(0.25, sample_1["totals"]["broker_s3_estimated_request_cost_usd"])
                self.assertEqual(6_000, sample_1["totals"]["bucket_stored_bytes"])
                self.assertEqual(7, sample_2["interval_totals"]["broker_http_accepted_produce_requests"])
                self.assertEqual(7, sample_2["interval_totals"]["broker_writer_append_shared_calls"])
                self.assertEqual(
                    7,
                    sample_2["interval_totals"][
                        "broker_writer_batch_oxia_write_success_count"
                    ],
                )
                self.assertEqual(
                    7.0,
                    sample_2["interval_totals"][
                        "broker_writer_batch_oxia_write_success_duration_seconds_total"
                    ],
                )
                self.assertEqual(5, sample_1["totals"]["broker_http_request_stage_append_shared_success_count"])
                self.assertEqual(
                    7,
                    sample_2["interval_totals"][
                        "broker_http_request_stage_append_shared_success_count"
                    ],
                )
                self.assertEqual(
                    7.0,
                    sample_2["interval_totals"][
                        "broker_http_request_stage_append_shared_success_duration_seconds_total"
                    ],
                )
                self.assertEqual(
                    7,
                    sample_2["interval_totals"][
                        "broker_batch_append_stage_future_wait_count"
                    ],
                )
                self.assertEqual(
                    7,
                    sample_2["interval_totals"][
                        "broker_partition_initialize_duration_cached_count"
                    ],
                )
                self.assertEqual(
                    7,
                    sample_2["interval_totals"][
                        "broker_partition_initialize_lock_wait_cached_count"
                    ],
                )
                self.assertEqual(48, sample_2["totals"]["broker_http_records_accepted"])
                self.assertAlmostEqual(0.50, sample_2["interval_totals"]["broker_s3_estimated_request_cost_usd"])
                self.assertEqual(9_000, sample_2["totals"]["bucket_stored_bytes"])
                self.assertEqual(14, sample_2["totals"]["bucket_object_count"])
                self.assertAlmostEqual(
                    0.40,
                    sample_2["totals"]["estimated_monthly_storage_cost_usd"],
                )
                self.assertEqual(2, summary["sample_count"])
                self.assertEqual(10, summary["broker_startup_span_ms"])
                self.assertEqual(
                    6.0,
                    summary["latest_process_groups"]["broker"]["cpu_percent_total"],
                )
                self.assertEqual(
                    48,
                    summary["reconciliation"]["broker_http_records_accepted"],
                )
                self.assertEqual(
                    48,
                    summary["reconciliation"]["client_successful_records"],
                )
                self.assertEqual(
                    "steady",
                    summary["reconciliation"]["latest_client_interval"]["phase"],
                )
                self.assertTrue(summary["artifact_presence"]["client_30s"])
                self.assertTrue(summary["artifact_presence"]["client_summary"])
                self.assertTrue(summary["artifact_presence"]["partition_manifest"])
                self.assertTrue(summary["artifact_presence"]["routing_manifest"])
                self.assertTrue(summary["artifact_presence"]["hammer_quarantine_trace"])
                self.assertTrue(summary["artifact_presence"]["kernel_netstat"])
                self.assertTrue(summary["artifact_presence"]["broker_http_transport_traces"])
                self.assertTrue(summary["artifact_presence"]["broker_batch_flush_traces"])
                self.assertEqual(2, summary["kernel_netstat_summary"]["sample_count"])
                self.assertEqual(
                    1,
                    summary["kernel_netstat_summary"]["delta"]["TcpExt.ListenOverflows"],
                )
                self.assertEqual(
                    4,
                    summary["kernel_netstat_summary"]["delta"]["TcpExt.ListenDrops"],
                )
                self.assertEqual(
                    6,
                    summary["kernel_netstat_summary"]["delta"]["Tcp.OutRsts"],
                )
                self.assertTrue((resources.run_dir / SUMMARY_FILENAME).exists())
            finally:
                release_port_reservations(reservations)

    def test_collect_sample_warns_on_missing_client_summary_and_broker_metrics(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T130500Z-collector-dev",
            )
            try:
                (resources.run_dir / "processes.json").write_text("[]\n", encoding="utf-8")
                healthy_url = resources.brokers[0].health_url().replace("/health", "/metrics")

                def http_get_json(url: str) -> dict[str, object]:
                    if url == healthy_url:
                        return _broker_metrics(
                            inbound=1,
                            accepted=1,
                            payload_bytes=512,
                            offsets_assigned=4,
                            s3_bytes=640,
                        )
                    raise RuntimeError("connection refused")

                sample = collect_sample(
                    resources.run_dir,
                    previous_sample=None,
                    sample_index=1,
                    http_get_json=http_get_json,
                    process_sampler=lambda payload: ([], []),
                    host_sampler=lambda previous_host, interval_seconds: (
                        {
                            "platform": "test",
                            "raw": {},
                        },
                        [],
                    ),
                )

                warning_blob = "\n".join(sample["warnings"])
                self.assertIn(CLIENT_SUMMARY_FILENAME, warning_blob)
                self.assertIn("broker metrics unavailable", warning_blob)
                self.assertEqual(1, sample["totals"]["broker_count_sampled"])
            finally:
                release_port_reservations(reservations)

    def test_write_summary_surfaces_client_and_broker_reconciliation_warnings(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T131000Z-collector-dev",
            )
            try:
                (resources.run_dir / "processes.json").write_text("[]\n", encoding="utf-8")
                (resources.run_dir / CLIENT_SUMMARY_FILENAME).write_text(
                    json.dumps(
                        {
                            "totals": {
                                "successful_records": 999,
                                "successful_bytes": 9999,
                            }
                        },
                        indent=2,
                        sort_keys=True,
                    )
                    + "\n",
                    encoding="utf-8",
                )
                (resources.run_dir / METRICS_30S_FILENAME).write_text(
                    json.dumps(
                        {
                            "collected_at_ms": 1,
                            "host": {"raw": {}},
                            "process_groups": {},
                            "totals": {
                                "broker_http_records_accepted": 10,
                                "broker_http_request_payload_bytes_accepted": 1024,
                                "broker_oxia_offsets_assigned": 10,
                            },
                            "warnings": [],
                        },
                        sort_keys=True,
                    )
                    + "\n",
                    encoding="utf-8",
                )

                summary = write_summary(resources.run_dir)

                warning_blob = "\n".join(summary["warnings"])
                self.assertIn(CLIENT_30S_FILENAME, warning_blob)
                self.assertIn("client successful records and broker accepted records diverged", warning_blob)
                self.assertIn("client successful bytes and broker accepted bytes diverged", warning_blob)
            finally:
                release_port_reservations(reservations)

    def test_write_summary_drops_stale_missing_client_summary_warning(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T131500Z-collector-dev",
            )
            try:
                (resources.run_dir / "processes.json").write_text("[]\n", encoding="utf-8")
                (resources.run_dir / CLIENT_SUMMARY_FILENAME).write_text(
                    json.dumps(
                        {
                            "totals": {
                                "connect_error_count": 3,
                                "timeout_count": 2,
                                "remap_event_count": 5,
                                "unroutable_partition_count": 7,
                                "successful_records": 48,
                                "successful_bytes": 12288,
                            }
                        },
                        indent=2,
                        sort_keys=True,
                    )
                    + "\n",
                    encoding="utf-8",
                )
                (resources.run_dir / METRICS_30S_FILENAME).write_text(
                    json.dumps(
                        {
                            "collected_at_ms": 1,
                            "host": {"raw": {}},
                            "process_groups": {},
                            "totals": {
                                "broker_http_records_accepted": 20,
                                "broker_http_request_payload_bytes_accepted": 4096,
                                "broker_oxia_offsets_assigned": 20,
                            },
                            "warnings": [
                                f"{CLIENT_SUMMARY_FILENAME} is missing; client-side reconciliation is incomplete",
                                "broker metrics unavailable for 000: connection refused",
                            ],
                        },
                        sort_keys=True,
                    )
                    + "\n"
                    + json.dumps(
                        {
                            "collected_at_ms": 2,
                            "host": {"raw": {}},
                            "process_groups": {},
                            "totals": {
                                "broker_http_records_accepted": 48,
                                "broker_http_request_payload_bytes_accepted": 12288,
                                "broker_oxia_offsets_assigned": 48,
                            },
                            "warnings": [],
                        },
                        sort_keys=True,
                    )
                    + "\n",
                    encoding="utf-8",
                )
                (resources.run_dir / "logs").mkdir(parents=True, exist_ok=True)
                (resources.run_dir / "logs" / QUARANTINE_EVENTS_FILENAME).write_text(
                    json.dumps(
                        {
                            "occurred_at_ms": 100,
                            "broker_id": "broker-000",
                            "reason": "connect_error",
                            "error_kind": "connection_reset",
                            "unavailable_until_ms": 5100,
                            "request_id": "req-1",
                            "status_code": 0,
                            "error_type": "*url.Error",
                            "error": "connection reset by peer",
                        },
                        sort_keys=True,
                    )
                    + "\n",
                    encoding="utf-8",
                )
                (
                    resources.run_dir / "logs" / "broker-000-http-transport-trace.jsonl"
                ).write_text(
                    json.dumps(
                        {
                            "broker_id": "broker-000",
                            "stage": "response_write",
                            "error_kind": "broken_pipe",
                            "error_type": "BrokenPipeError",
                            "started_at_ms": 200,
                            "ended_at_ms": 201,
                        },
                        sort_keys=True,
                    )
                    + "\n",
                    encoding="utf-8",
                )
                (resources.run_dir / "logs" / KERNEL_NETSTAT_FILENAME).write_text(
                    json.dumps(
                        {
                            "sampled_at_ms": 10,
                            "counters": {
                                "TcpExt": {"ListenDrops": 1, "ListenOverflows": 1},
                            },
                        },
                        sort_keys=True,
                    )
                    + "\n"
                    + json.dumps(
                        {
                            "sampled_at_ms": 20,
                            "counters": {
                                "TcpExt": {"ListenDrops": 3, "ListenOverflows": 4},
                            },
                        },
                        sort_keys=True,
                    )
                    + "\n",
                    encoding="utf-8",
                )

                summary = write_summary(resources.run_dir)

                warning_blob = "\n".join(summary["warnings"])
                self.assertIn("client observed 3 connect errors", warning_blob)
                self.assertIn("client observed 2 timeouts", warning_blob)
                self.assertNotIn("broker metrics unavailable", warning_blob)
                self.assertTrue(summary["artifact_presence"]["client_summary"])
                self.assertTrue(summary["artifact_presence"]["hammer_quarantine_trace"])
                self.assertTrue(summary["artifact_presence"]["kernel_netstat"])
                self.assertTrue(summary["artifact_presence"]["broker_http_transport_traces"])
                self.assertTrue(summary["reconciliation"]["client_summary_present"])
                self.assertEqual(48, summary["reconciliation"]["client_successful_records"])
                self.assertEqual(1, summary["client_quarantine_summary"]["event_count"])
                self.assertEqual(
                    3,
                    summary["kernel_netstat_summary"]["delta"]["TcpExt.ListenOverflows"],
                )
                self.assertEqual(
                    1,
                    summary["broker_transport_error_summary"]["by_error_kind"]["broken_pipe"],
                )
            finally:
                release_port_reservations(reservations)


if __name__ == "__main__":
    unittest.main()
