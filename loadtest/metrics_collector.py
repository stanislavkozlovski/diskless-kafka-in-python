from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys
import time
from typing import Any, Callable, Mapping, Sequence
from urllib import request as urllib_request

from loadtest.precreate import PARTITION_MANIFEST_FILENAME
from loadtest.orchestrate import (
    PROCESS_METADATA_FILENAME,
    load_run_scenario,
    load_stack_resources,
)
from loadtest.routing import ROUTING_MANIFEST_FILENAME

METRICS_30S_FILENAME = "metrics-30s.jsonl"
SUMMARY_FILENAME = "summary.json"
CLIENT_30S_FILENAME = "client-30s.jsonl"
CLIENT_SUMMARY_FILENAME = "client-summary.json"
REMAP_EVENTS_FILENAME = "remap-events.jsonl"
QUARANTINE_EVENTS_FILENAME = "broker-quarantine-events.jsonl"
KERNEL_NETSTAT_FILENAME = "kernel-netstat.jsonl"

_KERNEL_COUNTERS_OF_INTEREST = (
    ("TcpExt", "ListenOverflows"),
    ("TcpExt", "ListenDrops"),
    ("TcpExt", "TCPReqQFullDoCookies"),
    ("TcpExt", "TCPReqQFullDrop"),
    ("TcpExt", "TCPBacklogDrop"),
    ("TcpExt", "EmbryonicRsts"),
    ("Tcp", "ActiveOpens"),
    ("Tcp", "PassiveOpens"),
    ("Tcp", "AttemptFails"),
    ("Tcp", "EstabResets"),
    ("Tcp", "OutRsts"),
)

_DISK_DEVICE_RE = re.compile(
    r"^(sd[a-z]+|vd[a-z]+|xvd[a-z]+|nvme\d+n\d+|mmcblk\d+)$"
)


def collect_metrics(
    run_dir: str | Path,
    *,
    interval_seconds: float = 30.0,
    sample_count: int | None = None,
    duration_seconds: float | None = None,
    http_get_json: Callable[[str], dict[str, Any]] | None = None,
    process_sampler: Callable[[Sequence[dict[str, object]]], tuple[list[dict[str, object]], list[str]]]
    | None = None,
    host_sampler: Callable[[Mapping[str, object] | None, float | None], tuple[dict[str, object], list[str]]]
    | None = None,
) -> tuple[list[dict[str, object]], dict[str, object]]:
    resolved_run_dir = Path(run_dir)
    samples = read_metrics_samples(resolved_run_dir)
    started_at = time.monotonic()
    sample_index = len(samples)

    while True:
        previous = samples[-1] if samples else None
        sample = collect_sample(
            resolved_run_dir,
            previous_sample=previous,
            sample_index=sample_index + 1,
            http_get_json=http_get_json,
            process_sampler=process_sampler,
            host_sampler=host_sampler,
        )
        append_metrics_sample(resolved_run_dir, sample)
        samples.append(sample)
        sample_index += 1

        summary = write_summary(resolved_run_dir, samples)
        if sample_count is not None and sample_index >= sample_count:
            return samples, summary
        if duration_seconds is not None and (time.monotonic() - started_at) >= duration_seconds:
            return samples, summary
        if sample_count is None and duration_seconds is None:
            next_deadline = time.monotonic() + interval_seconds
        else:
            next_deadline = time.monotonic() + interval_seconds
        while True:
            remaining = next_deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(remaining, 0.25))


def collect_sample(
    run_dir: str | Path,
    *,
    previous_sample: Mapping[str, object] | None,
    sample_index: int,
    http_get_json: Callable[[str], dict[str, Any]] | None = None,
    process_sampler: Callable[[Sequence[dict[str, object]]], tuple[list[dict[str, object]], list[str]]]
    | None = None,
    host_sampler: Callable[[Mapping[str, object] | None, float | None], tuple[dict[str, object], list[str]]]
    | None = None,
) -> dict[str, object]:
    resolved_run_dir = Path(run_dir)
    resources = load_stack_resources(resolved_run_dir)
    scenario = load_run_scenario(resolved_run_dir)
    process_payload = _read_process_payload(resolved_run_dir)
    warnings: list[str] = []
    fetch_json = http_get_json or _fetch_http_json
    sample_processes = process_sampler or collect_process_samples
    sample_host = host_sampler or collect_host_metrics

    now_ms = int(time.time() * 1000)
    previous_collected_at = previous_sample.get("collected_at_ms") if previous_sample is not None else None
    interval_actual_seconds: float | None = None
    if isinstance(previous_collected_at, int):
        interval_actual_seconds = max((now_ms - previous_collected_at) / 1000.0, 0.0)

    brokers: dict[str, dict[str, object]] = {}
    successful_broker_metrics: dict[str, dict[str, Any]] = {}
    for broker in resources.brokers:
        broker_entry: dict[str, object] = {
            "broker_id": broker.broker_id,
            "host": broker.host,
            "port": broker.port,
        }
        try:
            payload = fetch_json(f"http://{broker.host}:{broker.port}/metrics")
        except Exception as exc:
            broker_entry["ok"] = False
            broker_entry["error"] = str(exc)
            warnings.append(f"broker metrics unavailable for {broker.broker_id}: {exc}")
        else:
            broker_entry["ok"] = True
            broker_entry["metrics"] = payload
            successful_broker_metrics[broker.broker_id] = payload
        brokers[broker.broker_id] = broker_entry

    consumers: dict[str, dict[str, object]] = {}
    for consumer in resources.consumers:
        consumer_entry: dict[str, object] = {
            "consumer_id": consumer.consumer_id,
            "host": consumer.host,
            "port": consumer.port,
        }
        try:
            payload = fetch_json(f"http://{consumer.host}:{consumer.port}/metrics")
        except Exception as exc:
            consumer_entry["ok"] = False
            consumer_entry["error"] = str(exc)
            warnings.append(f"consumer metrics unavailable for {consumer.consumer_id}: {exc}")
        else:
            consumer_entry["ok"] = True
            consumer_entry["metrics"] = payload
        consumers[consumer.consumer_id] = consumer_entry

    compactors: dict[str, dict[str, object]] = {}
    for compactor in resources.compactors:
        compactor_entry: dict[str, object] = {
            "compactor_id": compactor.compactor_id,
            "host": compactor.host,
            "port": compactor.port,
        }
        try:
            payload = fetch_json(f"http://{compactor.host}:{compactor.port}/metrics")
        except Exception as exc:
            compactor_entry["ok"] = False
            compactor_entry["error"] = str(exc)
            warnings.append(f"compactor metrics unavailable for {compactor.compactor_id}: {exc}")
        else:
            compactor_entry["ok"] = True
            compactor_entry["metrics"] = payload
        compactors[compactor.compactor_id] = compactor_entry

    process_samples, process_warnings = sample_processes(process_payload)
    warnings.extend(process_warnings)

    previous_host = None
    if previous_sample is not None:
        raw_host = previous_sample.get("host")
        if isinstance(raw_host, Mapping):
            previous_host = raw_host
    host_metrics, host_warnings = sample_host(previous_host, interval_actual_seconds)
    warnings.extend(host_warnings)

    client_summary, client_warnings = _read_client_summary(resolved_run_dir)
    warnings.extend(client_warnings)

    totals = aggregate_broker_totals(successful_broker_metrics)
    interval_totals = (
        diff_numeric_totals(
            previous_sample.get("totals") if previous_sample is not None else None,
            totals,
        )
        if previous_sample is not None
        else {}
    )
    sample = {
        "sample_index": sample_index,
        "scenario_name": scenario.scenario_name,
        "collected_at_ms": now_ms,
        "interval_seconds": interval_actual_seconds,
        "warnings": warnings,
        "brokers": brokers,
        "consumers": consumers,
        "compactors": compactors,
        "processes": process_samples,
        "process_groups": aggregate_process_groups(process_samples),
        "host": host_metrics,
        "totals": totals,
        "interval_totals": interval_totals,
        "client_summary": client_summary,
    }
    return sample


def read_metrics_samples(run_dir: str | Path) -> list[dict[str, object]]:
    path = Path(run_dir) / METRICS_30S_FILENAME
    if not path.exists():
        return []
    samples: list[dict[str, object]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        payload = json.loads(stripped)
        if not isinstance(payload, dict):
            raise ValueError(f"{path} must contain one JSON object per line")
        samples.append(payload)
    return samples


def append_metrics_sample(run_dir: str | Path, sample: Mapping[str, object]) -> None:
    path = Path(run_dir) / METRICS_30S_FILENAME
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(sample, sort_keys=True) + "\n")


def write_summary(
    run_dir: str | Path,
    samples: Sequence[Mapping[str, object]] | None = None,
) -> dict[str, object]:
    resolved_run_dir = Path(run_dir)
    resolved_samples = list(samples) if samples is not None else read_metrics_samples(resolved_run_dir)
    scenario = load_run_scenario(resolved_run_dir)
    process_payload = _read_process_payload(resolved_run_dir)
    latest = resolved_samples[-1] if resolved_samples else None
    earliest = resolved_samples[0] if resolved_samples else None
    warnings = (
        [
            warning
            for warning in latest.get("warnings", [])
            if isinstance(warning, str)
        ]
        if latest is not None
        else []
    )
    artifact_presence = _artifact_presence(resolved_run_dir)
    latest_totals = latest.get("totals", {}) if latest is not None else {}
    if earliest is not None and latest is not None:
        cumulative_totals = diff_numeric_totals(
            earliest.get("totals"),
            latest.get("totals"),
        )
    else:
        cumulative_totals = {}

    if not isinstance(latest_totals, Mapping):
        latest_totals = {}
    if not isinstance(cumulative_totals, Mapping):
        cumulative_totals = {}

    client_summary, client_summary_warnings = _read_client_summary(resolved_run_dir)
    warnings.extend(client_summary_warnings)
    latest_client_interval, client_interval_warnings = _read_latest_client_interval(resolved_run_dir)
    warnings.extend(client_interval_warnings)
    client_failures = _extract_client_failure_counts(client_summary)
    quarantine_summary = _summarize_quarantine_events(resolved_run_dir)
    broker_transport_error_summary = _summarize_broker_transport_errors(resolved_run_dir)
    kernel_netstat_summary = _summarize_kernel_netstat(resolved_run_dir)

    startup_span_ms = _broker_startup_span_ms(process_payload)
    client_totals = _extract_client_totals(client_summary)
    reconciliation = {
        "client_summary_present": client_summary is not None,
        "client_summary": client_summary,
        "latest_client_interval": latest_client_interval,
        "client_successful_records": client_totals.get("successful_records"),
        "client_successful_bytes": client_totals.get("successful_bytes"),
        "broker_http_records_accepted": latest_totals.get("broker_http_records_accepted"),
        "broker_http_request_payload_bytes_accepted": latest_totals.get(
            "broker_http_request_payload_bytes_accepted"
        ),
        "broker_oxia_offsets_assigned": latest_totals.get("broker_oxia_offsets_assigned"),
        "broker_s3_put_uploaded_bytes": latest_totals.get("broker_s3_put_uploaded_bytes"),
    }
    if (
        reconciliation["broker_http_records_accepted"] is not None
        and reconciliation["broker_oxia_offsets_assigned"] is not None
        and reconciliation["broker_http_records_accepted"]
        != reconciliation["broker_oxia_offsets_assigned"]
    ):
        warnings.append(
            "broker records accepted and Oxia offsets assigned diverged in the latest sample"
        )
    if (
        reconciliation["client_successful_records"] is not None
        and reconciliation["broker_http_records_accepted"] is not None
        and reconciliation["client_successful_records"]
        != reconciliation["broker_http_records_accepted"]
    ):
        warnings.append(
            "client successful records and broker accepted records diverged in the final summary"
        )
    if (
        reconciliation["client_successful_bytes"] is not None
        and reconciliation["broker_http_request_payload_bytes_accepted"] is not None
        and reconciliation["client_successful_bytes"]
        != reconciliation["broker_http_request_payload_bytes_accepted"]
    ):
        warnings.append(
            "client successful bytes and broker accepted bytes diverged in the final summary"
        )
    connect_error_count = client_failures.get("connect_error_count")
    if isinstance(connect_error_count, int) and connect_error_count > 0:
        warnings.append(f"client observed {connect_error_count} connect errors")
    timeout_count = client_failures.get("timeout_count")
    if isinstance(timeout_count, int) and timeout_count > 0:
        warnings.append(f"client observed {timeout_count} timeouts")

    summary = {
        "scenario_name": scenario.scenario_name,
        "run_dir": str(resolved_run_dir),
        "sample_count": len(resolved_samples),
        "first_sample_at_ms": None if earliest is None else earliest.get("collected_at_ms"),
        "last_sample_at_ms": None if latest is None else latest.get("collected_at_ms"),
        "latest_totals": latest_totals,
        "cumulative_totals": cumulative_totals,
        "latest_process_groups": {}
        if latest is None
        else latest.get("process_groups", {}),
        "latest_host": {} if latest is None else _strip_host_raw(latest.get("host")),
        "latest_compactors": {} if latest is None else latest.get("compactors", {}),
        "artifact_presence": artifact_presence,
        "broker_startup_span_ms": startup_span_ms,
        "client_failure_counts": client_failures,
        "client_quarantine_summary": quarantine_summary,
        "broker_transport_error_summary": broker_transport_error_summary,
        "kernel_netstat_summary": kernel_netstat_summary,
        "warnings": sorted(set(warnings)),
        "reconciliation": reconciliation,
    }
    output_path = resolved_run_dir / SUMMARY_FILENAME
    output_path.write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return summary


def aggregate_broker_totals(
    broker_metrics: Mapping[str, Mapping[str, Any]],
) -> dict[str, int | float]:
    totals = {
        "broker_count_sampled": len(broker_metrics),
        "broker_http_inbound_requests": 0,
        "broker_http_accepted_produce_requests": 0,
        "broker_http_rejected_produce_requests": 0,
        "broker_http_backpressure_rejected_count": 0,
        "broker_http_records_accepted": 0,
        "broker_http_request_payload_bytes_accepted": 0,
        "broker_oxia_offsets_assigned": 0,
        "broker_oxia_offset_ranges_committed": 0,
        "broker_oxia_index_entries_written": 0,
        "broker_s3_put_request_count": 0,
        "broker_s3_put_uploaded_bytes": 0,
        "broker_writer_append_shared_calls": 0,
        "broker_writer_append_shared_groups_total": 0,
        "broker_writer_append_shared_records_total": 0,
        "broker_writer_append_shared_payload_bytes_total": 0,
        "broker_writer_batch_oxia_write_success_count": 0,
        "broker_writer_batch_oxia_write_success_duration_seconds_total": 0.0,
        "broker_writer_batch_oxia_write_partial_error_count": 0,
        "broker_writer_batch_oxia_write_partial_error_duration_seconds_total": 0.0,
        "broker_writer_batch_oxia_write_error_count": 0,
        "broker_writer_batch_oxia_write_error_duration_seconds_total": 0.0,
        "broker_s3_estimated_request_cost_usd": 0.0,
        "bucket_stored_bytes": 0,
        "bucket_stored_gb": 0.0,
        "bucket_object_count": 0,
        "estimated_monthly_storage_cost_usd": 0.0,
    }
    for payload in broker_metrics.values():
        http = payload.get("http", {})
        oxia = payload.get("oxia", {})
        s3 = payload.get("s3", {})
        writer = payload.get("writer", {})
        if isinstance(http, Mapping):
            totals["broker_http_inbound_requests"] += _int_metric(http, "inbound_requests")
            totals["broker_http_accepted_produce_requests"] += _int_metric(
                http, "accepted_produce_requests"
            )
            totals["broker_http_rejected_produce_requests"] += _int_metric(
                http, "rejected_produce_requests"
            )
            totals["broker_http_backpressure_rejected_count"] += _int_metric(
                http, "backpressure_rejected_count"
            )
            totals["broker_http_records_accepted"] += _int_metric(http, "records_accepted")
            totals["broker_http_request_payload_bytes_accepted"] += _int_metric(
                http, "request_payload_bytes_accepted"
            )
            _accumulate_histogram_rollups(
                totals,
                prefix="broker_http_request_stage",
                histograms=http.get("request_stage_duration_seconds"),
            )
        batching = payload.get("batching", {})
        if isinstance(batching, Mapping):
            _accumulate_histogram_rollups(
                totals,
                prefix="broker_batch_append_stage",
                histograms=batching.get("append_stage_duration_seconds"),
            )
            _accumulate_histogram_rollups(
                totals,
                prefix="broker_partition_initialize_duration",
                histograms=batching.get("partition_initialize_duration_seconds"),
            )
            _accumulate_histogram_rollups(
                totals,
                prefix="broker_partition_initialize_lock_wait",
                histograms=batching.get("partition_initialize_lock_wait_seconds"),
            )
        if isinstance(oxia, Mapping):
            totals["broker_oxia_offsets_assigned"] += _int_metric(oxia, "offsets_assigned")
            totals["broker_oxia_offset_ranges_committed"] += _int_metric(
                oxia, "offset_ranges_committed"
            )
            totals["broker_oxia_index_entries_written"] += _int_metric(
                oxia, "index_entries_written"
            )
        if isinstance(s3, Mapping):
            totals["broker_s3_put_request_count"] += _int_metric(s3, "put_request_count")
            totals["broker_s3_put_uploaded_bytes"] += _int_metric(s3, "put_uploaded_bytes")
            billing = s3.get("billing", {})
            if isinstance(billing, Mapping):
                totals["broker_s3_estimated_request_cost_usd"] += _float_metric(
                    billing,
                    "estimated_request_cost_usd",
                )
                totals["bucket_stored_bytes"] = max(
                    int(totals["bucket_stored_bytes"]),
                    _int_metric(billing, "bucket_stored_bytes"),
                )
                totals["bucket_stored_gb"] = max(
                    float(totals["bucket_stored_gb"]),
                    _float_metric(billing, "bucket_stored_gb"),
                )
                totals["bucket_object_count"] = max(
                    int(totals["bucket_object_count"]),
                    _int_metric(billing, "bucket_object_count"),
                )
                totals["estimated_monthly_storage_cost_usd"] = max(
                    float(totals["estimated_monthly_storage_cost_usd"]),
                    _float_metric(billing, "estimated_monthly_storage_cost_usd"),
                )
        if isinstance(writer, Mapping):
            totals["broker_writer_append_shared_calls"] += _int_metric(
                writer,
                "append_shared_calls",
            )
            totals["broker_writer_append_shared_groups_total"] += _int_metric(
                writer,
                "append_shared_groups_total",
            )
            totals["broker_writer_append_shared_records_total"] += _int_metric(
                writer,
                "append_shared_records_total",
            )
            totals["broker_writer_append_shared_payload_bytes_total"] += _int_metric(
                writer,
                "append_shared_payload_bytes_total",
            )
            batch_oxia_write = writer.get("batch_oxia_write_duration_seconds")
            if isinstance(batch_oxia_write, Mapping):
                for result in ("success", "partial_error", "error"):
                    histogram = batch_oxia_write.get(result)
                    if not isinstance(histogram, Mapping):
                        continue
                    totals[f"broker_writer_batch_oxia_write_{result}_count"] += (
                        _int_metric(histogram, "count")
                    )
                    totals[
                        f"broker_writer_batch_oxia_write_{result}_duration_seconds_total"
                    ] += _float_metric(histogram, "total")
    return totals


def diff_numeric_totals(
    previous: object,
    current: Mapping[str, object],
) -> dict[str, int | float]:
    if not isinstance(previous, Mapping):
        return {}
    diffs: dict[str, int | float] = {}
    for key, value in current.items():
        previous_value = previous.get(key)
        if (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and isinstance(previous_value, (int, float))
            and not isinstance(previous_value, bool)
        ):
            diffs[key] = value - previous_value
    return diffs


def aggregate_process_groups(
    process_samples: Sequence[Mapping[str, object]],
) -> dict[str, dict[str, object]]:
    groups: dict[str, dict[str, object]] = {}
    for process in process_samples:
        kind = process.get("kind")
        if not isinstance(kind, str):
            continue
        group = groups.setdefault(
            kind,
            {
                "process_count": 0,
                "running_count": 0,
                "cpu_percent_total": 0.0,
                "rss_kib_total": 0,
            },
        )
        group["process_count"] += 1
        if process.get("running") is True:
            group["running_count"] += 1
        cpu_percent = process.get("cpu_percent")
        if isinstance(cpu_percent, (int, float)):
            group["cpu_percent_total"] += float(cpu_percent)
        rss_kib = process.get("rss_kib")
        if isinstance(rss_kib, int):
            group["rss_kib_total"] += rss_kib
    return groups


def collect_process_samples(
    process_payload: Sequence[dict[str, object]],
) -> tuple[list[dict[str, object]], list[str]]:
    entries = [
        {
            "name": process.get("name"),
            "pid": process.get("pid"),
            "running": bool(process.get("running")),
            "started_at_ms": process.get("started_at_ms"),
            "log_path": process.get("log_path"),
            "kind": classify_process_kind(process.get("name")),
            "cpu_percent": None,
            "rss_kib": None,
        }
        for process in process_payload
    ]
    warnings: list[str] = []
    pids = [
        str(entry["pid"])
        for entry in entries
        if isinstance(entry.get("pid"), int) and entry["running"] is True
    ]
    if not pids:
        return entries, warnings

    completed = subprocess.run(
        ["ps", "-o", "pid=", "-o", "pcpu=", "-o", "rss=", "-p", ",".join(pids)],
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        warnings.append(f"failed to sample process metrics with ps: {completed.stderr.strip()}")
        return entries, warnings

    by_pid = {
        entry["pid"]: entry
        for entry in entries
        if isinstance(entry.get("pid"), int)
    }
    seen_pids: set[int] = set()
    for line in completed.stdout.splitlines():
        parts = line.split()
        if len(parts) != 3:
            continue
        try:
            pid = int(parts[0])
            cpu_percent = float(parts[1])
            rss_kib = int(parts[2])
        except ValueError:
            continue
        if pid not in by_pid:
            continue
        seen_pids.add(pid)
        by_pid[pid]["cpu_percent"] = cpu_percent
        by_pid[pid]["rss_kib"] = rss_kib

    missing = sorted(pid for pid in by_pid if by_pid[pid]["running"] is True and pid not in seen_pids)
    for pid in missing:
        warnings.append(f"ps did not return metrics for pid {pid}")
    return entries, warnings


def collect_host_metrics(
    previous_host: Mapping[str, object] | None,
    interval_seconds: float | None,
) -> tuple[dict[str, object], list[str]]:
    if sys.platform.startswith("linux") and Path("/proc/stat").exists():
        return _collect_linux_host_metrics(previous_host, interval_seconds)
    if sys.platform == "darwin":
        return _collect_darwin_host_metrics(previous_host, interval_seconds)
    return (
        {
            "platform": sys.platform,
            "cpu_percent": None,
            "memory_total_bytes": None,
            "memory_available_bytes": None,
            "disk_write_bytes_total": None,
            "disk_write_bytes_per_sec": None,
            "memory_dirty_bytes": None,
            "memory_writeback_bytes": None,
            "memory_writeback_tmp_bytes": None,
            "vmstat_nr_dirty": None,
            "vmstat_nr_writeback": None,
            "vmstat_nr_writeback_temp": None,
            "vmstat_nr_dirtied": None,
            "vmstat_nr_written": None,
            "vmstat_nr_dirty_threshold": None,
            "vmstat_nr_dirty_background_threshold": None,
            "network_rx_bytes_total": None,
            "network_tx_bytes_total": None,
            "network_rx_bytes_per_sec": None,
            "network_tx_bytes_per_sec": None,
            "raw": {},
        },
        [f"host metrics are not implemented for platform {sys.platform}"],
    )


def classify_process_kind(name: object) -> str:
    if not isinstance(name, str):
        return "other"
    if name.startswith("broker-"):
        return "broker"
    if name.startswith("oxia-"):
        return "oxia"
    if name == "minio":
        return "minio"
    if "hammer" in name:
        return "load_generator"
    return "other"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Collect load-test broker/process/host metrics into JSONL artifacts.",
    )
    parser.add_argument("--run-dir", required=True)
    parser.add_argument("--interval-seconds", type=float, default=30.0)
    parser.add_argument("--samples", type=int)
    parser.add_argument("--duration-seconds", type=float)
    parser.add_argument("--once", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    sample_count = 1 if args.once else args.samples
    try:
        collect_metrics(
            args.run_dir,
            interval_seconds=args.interval_seconds,
            sample_count=sample_count,
            duration_seconds=args.duration_seconds,
        )
    except KeyboardInterrupt:
        write_summary(args.run_dir)
    print(str(Path(args.run_dir) / SUMMARY_FILENAME))
    return 0


def _collect_linux_host_metrics(
    previous_host: Mapping[str, object] | None,
    interval_seconds: float | None,
) -> tuple[dict[str, object], list[str]]:
    warnings: list[str] = []
    cpu_fields = Path("/proc/stat").read_text(encoding="utf-8").splitlines()[0].split()[1:]
    cpu_numbers = [int(value) for value in cpu_fields]
    cpu_total = sum(cpu_numbers)
    cpu_idle = cpu_numbers[3] + (cpu_numbers[4] if len(cpu_numbers) > 4 else 0)

    meminfo = _read_linux_meminfo()
    vmstat = _read_linux_vmstat()
    disk_write_bytes_total = _read_linux_disk_write_bytes_total()
    network_rx_total, network_tx_total = _read_linux_network_totals()

    cpu_percent = None
    disk_write_bytes_per_sec = None
    network_rx_bytes_per_sec = None
    network_tx_bytes_per_sec = None
    if previous_host is not None and interval_seconds and interval_seconds > 0:
        previous_raw = previous_host.get("raw")
        if isinstance(previous_raw, Mapping):
            previous_cpu_total = previous_raw.get("cpu_total_ticks")
            previous_cpu_idle = previous_raw.get("cpu_idle_ticks")
            if isinstance(previous_cpu_total, int) and isinstance(previous_cpu_idle, int):
                delta_total = cpu_total - previous_cpu_total
                delta_idle = cpu_idle - previous_cpu_idle
                if delta_total > 0:
                    cpu_percent = ((delta_total - delta_idle) / delta_total) * 100.0
            previous_disk_total = previous_raw.get("disk_write_bytes_total")
            if isinstance(previous_disk_total, int):
                disk_write_bytes_per_sec = (disk_write_bytes_total - previous_disk_total) / interval_seconds
            previous_rx_total = previous_raw.get("network_rx_bytes_total")
            previous_tx_total = previous_raw.get("network_tx_bytes_total")
            if isinstance(previous_rx_total, int):
                network_rx_bytes_per_sec = (network_rx_total - previous_rx_total) / interval_seconds
            if isinstance(previous_tx_total, int):
                network_tx_bytes_per_sec = (network_tx_total - previous_tx_total) / interval_seconds

    return (
        {
            "platform": "linux",
            "cpu_percent": cpu_percent,
            "memory_total_bytes": meminfo.get("MemTotal"),
            "memory_available_bytes": meminfo.get("MemAvailable"),
            "memory_used_bytes": None
            if meminfo.get("MemTotal") is None or meminfo.get("MemAvailable") is None
            else meminfo["MemTotal"] - meminfo["MemAvailable"],
            "memory_dirty_bytes": meminfo.get("Dirty"),
            "memory_writeback_bytes": meminfo.get("Writeback"),
            "memory_writeback_tmp_bytes": meminfo.get("WritebackTmp"),
            "disk_write_bytes_total": disk_write_bytes_total,
            "disk_write_bytes_per_sec": disk_write_bytes_per_sec,
            "vmstat_nr_dirty": vmstat.get("nr_dirty"),
            "vmstat_nr_writeback": vmstat.get("nr_writeback"),
            "vmstat_nr_writeback_temp": vmstat.get("nr_writeback_temp"),
            "vmstat_nr_dirtied": vmstat.get("nr_dirtied"),
            "vmstat_nr_written": vmstat.get("nr_written"),
            "vmstat_nr_dirty_threshold": vmstat.get("nr_dirty_threshold"),
            "vmstat_nr_dirty_background_threshold": vmstat.get(
                "nr_dirty_background_threshold"
            ),
            "network_rx_bytes_total": network_rx_total,
            "network_tx_bytes_total": network_tx_total,
            "network_rx_bytes_per_sec": network_rx_bytes_per_sec,
            "network_tx_bytes_per_sec": network_tx_bytes_per_sec,
            "raw": {
                "cpu_total_ticks": cpu_total,
                "cpu_idle_ticks": cpu_idle,
                "disk_write_bytes_total": disk_write_bytes_total,
                "network_rx_bytes_total": network_rx_total,
                "network_tx_bytes_total": network_tx_total,
            },
        },
        warnings,
    )


def _collect_darwin_host_metrics(
    previous_host: Mapping[str, object] | None,
    interval_seconds: float | None,
) -> tuple[dict[str, object], list[str]]:
    warnings: list[str] = []
    memory_total_bytes = _read_darwin_memsize()
    memory_available_bytes = _read_darwin_available_memory()
    cpu_percent = _read_darwin_cpu_percent()
    network_rx_total, network_tx_total = _read_darwin_network_totals()
    network_rx_bytes_per_sec = None
    network_tx_bytes_per_sec = None
    if previous_host is not None and interval_seconds and interval_seconds > 0:
        previous_raw = previous_host.get("raw")
        if isinstance(previous_raw, Mapping):
            previous_rx_total = previous_raw.get("network_rx_bytes_total")
            previous_tx_total = previous_raw.get("network_tx_bytes_total")
            if isinstance(previous_rx_total, int):
                network_rx_bytes_per_sec = (network_rx_total - previous_rx_total) / interval_seconds
            if isinstance(previous_tx_total, int):
                network_tx_bytes_per_sec = (network_tx_total - previous_tx_total) / interval_seconds
    warnings.append("host disk write metrics are unavailable on Darwin without extra tooling")
    return (
        {
            "platform": "darwin",
            "cpu_percent": cpu_percent,
            "memory_total_bytes": memory_total_bytes,
            "memory_available_bytes": memory_available_bytes,
            "memory_used_bytes": None
            if memory_total_bytes is None or memory_available_bytes is None
            else memory_total_bytes - memory_available_bytes,
            "disk_write_bytes_total": None,
            "disk_write_bytes_per_sec": None,
            "memory_dirty_bytes": None,
            "memory_writeback_bytes": None,
            "memory_writeback_tmp_bytes": None,
            "vmstat_nr_dirty": None,
            "vmstat_nr_writeback": None,
            "vmstat_nr_writeback_temp": None,
            "vmstat_nr_dirtied": None,
            "vmstat_nr_written": None,
            "vmstat_nr_dirty_threshold": None,
            "vmstat_nr_dirty_background_threshold": None,
            "network_rx_bytes_total": network_rx_total,
            "network_tx_bytes_total": network_tx_total,
            "network_rx_bytes_per_sec": network_rx_bytes_per_sec,
            "network_tx_bytes_per_sec": network_tx_bytes_per_sec,
            "raw": {
                "network_rx_bytes_total": network_rx_total,
                "network_tx_bytes_total": network_tx_total,
            },
        },
        warnings,
    )


def _read_process_payload(run_dir: str | Path) -> list[dict[str, object]]:
    path = Path(run_dir) / PROCESS_METADATA_FILENAME
    if not path.exists():
        return []
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, list):
        raise ValueError(f"{path} must contain a JSON list")
    return [item for item in payload if isinstance(item, dict)]


def _read_client_summary(run_dir: str | Path) -> tuple[dict[str, object] | None, list[str]]:
    summary_path = Path(run_dir) / CLIENT_SUMMARY_FILENAME
    warnings: list[str] = []
    if not summary_path.exists():
        warnings.append(
            f"{CLIENT_SUMMARY_FILENAME} is missing; client-side reconciliation is incomplete"
        )
        return None, warnings
    payload = json.loads(summary_path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        warnings.append(f"{CLIENT_SUMMARY_FILENAME} must contain a JSON object")
        return None, warnings
    return payload, warnings


def _read_latest_client_interval(run_dir: str | Path) -> tuple[dict[str, object] | None, list[str]]:
    path = Path(run_dir) / CLIENT_30S_FILENAME
    warnings: list[str] = []
    payload = _read_latest_jsonl_object(path)
    if payload is None:
        warnings.append(
            f"{CLIENT_30S_FILENAME} is missing or empty; client interval reconciliation is incomplete"
        )
        return None, warnings
    return payload, warnings


def _fetch_http_json(url: str) -> dict[str, Any]:
    with urllib_request.urlopen(url, timeout=3.0) as response:
        if response.status < 200 or response.status >= 300:
            raise RuntimeError(f"{url} returned HTTP {response.status}")
        payload = json.loads(response.read().decode("utf-8"))
        if not isinstance(payload, dict):
            raise RuntimeError(f"{url} did not return a JSON object")
        return payload


def _read_linux_meminfo() -> dict[str, int]:
    meminfo: dict[str, int] = {}
    for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
        key, _, rest = line.partition(":")
        parts = rest.strip().split()
        if not parts:
            continue
        try:
            value = int(parts[0]) * 1024
        except ValueError:
            continue
        meminfo[key] = value
    return meminfo


def _read_linux_vmstat() -> dict[str, int]:
    vmstat: dict[str, int] = {}
    for line in Path("/proc/vmstat").read_text(encoding="utf-8").splitlines():
        key, _, raw_value = line.partition(" ")
        if key not in {
            "nr_dirty",
            "nr_writeback",
            "nr_writeback_temp",
            "nr_dirtied",
            "nr_written",
            "nr_dirty_threshold",
            "nr_dirty_background_threshold",
        }:
            continue
        try:
            vmstat[key] = int(raw_value.strip())
        except ValueError:
            continue
    return vmstat


def _read_linux_disk_write_bytes_total() -> int:
    total = 0
    for line in Path("/proc/diskstats").read_text(encoding="utf-8").splitlines():
        parts = line.split()
        if len(parts) < 10:
            continue
        device = parts[2]
        if not _DISK_DEVICE_RE.fullmatch(device):
            continue
        total += int(parts[9]) * 512
    return total


def _read_linux_network_totals() -> tuple[int, int]:
    total_rx = 0
    total_tx = 0
    for line in Path("/proc/net/dev").read_text(encoding="utf-8").splitlines()[2:]:
        if ":" not in line:
            continue
        name, _, rest = line.partition(":")
        interface = name.strip()
        if interface == "lo":
            continue
        fields = rest.split()
        if len(fields) < 16:
            continue
        total_rx += int(fields[0])
        total_tx += int(fields[8])
    return total_rx, total_tx


def _read_darwin_memsize() -> int | None:
    completed = _run_text_command(("sysctl", "-n", "hw.memsize"))
    if completed.returncode != 0:
        return None
    try:
        return int(completed.stdout.strip())
    except ValueError:
        return None


def _read_darwin_available_memory() -> int | None:
    completed = _run_text_command(("vm_stat",))
    if completed.returncode != 0:
        return None
    page_size = None
    free_pages = 0
    speculative_pages = 0
    inactive_pages = 0
    for line in completed.stdout.splitlines():
        if "page size of" in line:
            match = re.search(r"page size of (\d+) bytes", line)
            if match is not None:
                page_size = int(match.group(1))
        if ":" not in line:
            continue
        key, _, value = line.partition(":")
        try:
            page_count = int(value.strip().rstrip("."))
        except ValueError:
            continue
        if key == "Pages free":
            free_pages = page_count
        elif key == "Pages speculative":
            speculative_pages = page_count
        elif key == "Pages inactive":
            inactive_pages = page_count
    if page_size is None:
        return None
    return (free_pages + speculative_pages + inactive_pages) * page_size


def _read_darwin_cpu_percent() -> float | None:
    completed = _run_text_command(("top", "-l", "1", "-n", "0"))
    if completed.returncode != 0:
        return None
    for line in completed.stdout.splitlines():
        if "CPU usage:" not in line:
            continue
        match = re.search(r"CPU usage:\s*([0-9.]+)% user,\s*([0-9.]+)% sys", line)
        if match is None:
            continue
        return float(match.group(1)) + float(match.group(2))
    return None


def _read_darwin_network_totals() -> tuple[int | None, int | None]:
    completed = _run_text_command(("netstat", "-ib"))
    if completed.returncode != 0:
        return None, None
    ibytes_by_name: dict[str, int] = {}
    obytes_by_name: dict[str, int] = {}
    for line in completed.stdout.splitlines()[1:]:
        parts = line.split()
        if len(parts) < 11:
            continue
        name = parts[0]
        if name == "lo0":
            continue
        try:
            ibytes = int(parts[-2])
            obytes = int(parts[-1])
        except ValueError:
            continue
        ibytes_by_name[name] = max(ibytes_by_name.get(name, 0), ibytes)
        obytes_by_name[name] = max(obytes_by_name.get(name, 0), obytes)
    if not ibytes_by_name and not obytes_by_name:
        return None, None
    return sum(ibytes_by_name.values()), sum(obytes_by_name.values())


def _run_text_command(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        list(argv),
        capture_output=True,
        text=True,
        check=False,
    )


def _broker_startup_span_ms(process_payload: Sequence[Mapping[str, object]]) -> int | None:
    broker_times = sorted(
        int(started_at_ms)
        for process in process_payload
        if isinstance(process.get("name"), str)
        and str(process.get("name")).startswith("broker-")
        and isinstance((started_at_ms := process.get("started_at_ms")), int)
    )
    if len(broker_times) < 2:
        return 0 if broker_times else None
    return broker_times[-1] - broker_times[0]


def _int_metric(payload: Mapping[str, Any], key: str) -> int:
    value = payload.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        return 0
    return value


def _float_metric(payload: Mapping[str, Any], key: str) -> float:
    value = payload.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0.0
    return float(value)


def _accumulate_histogram_rollups(
    totals: dict[str, int | float],
    *,
    prefix: str,
    histograms: object,
) -> None:
    if not isinstance(histograms, Mapping):
        return
    for name, raw_histogram in histograms.items():
        if not isinstance(name, str) or not isinstance(raw_histogram, Mapping):
            continue
        metric_key = _metric_key_component(name)
        count = raw_histogram.get("count")
        total = raw_histogram.get("total")
        if isinstance(count, int) and not isinstance(count, bool):
            totals[f"{prefix}_{metric_key}_count"] = (
                totals.get(f"{prefix}_{metric_key}_count", 0) + count
            )
        if isinstance(total, (int, float)) and not isinstance(total, bool):
            totals[f"{prefix}_{metric_key}_duration_seconds_total"] = (
                totals.get(f"{prefix}_{metric_key}_duration_seconds_total", 0.0)
                + float(total)
            )


def _metric_key_component(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9]+", "_", value).strip("_").lower() or "unknown"


def _strip_host_raw(host_payload: object) -> object:
    if not isinstance(host_payload, Mapping):
        return host_payload
    return {
        key: value
        for key, value in host_payload.items()
        if key != "raw"
    }


def _artifact_presence(run_dir: Path) -> dict[str, bool]:
    return {
        "resolved_config": (run_dir / "resolved-config.json").exists(),
        "brokers": (run_dir / "brokers.json").exists(),
        "ports": (run_dir / "ports.json").exists(),
        "processes": (run_dir / PROCESS_METADATA_FILENAME).exists(),
        "environment": (run_dir / "environment.json").exists(),
        "git": (run_dir / "git.json").exists(),
        "partition_manifest": (run_dir / PARTITION_MANIFEST_FILENAME).exists(),
        "routing_manifest": (run_dir / ROUTING_MANIFEST_FILENAME).exists(),
        "client_30s": (run_dir / CLIENT_30S_FILENAME).exists(),
        "client_summary": (run_dir / CLIENT_SUMMARY_FILENAME).exists(),
        "metrics_30s": (run_dir / METRICS_30S_FILENAME).exists(),
        "summary": (run_dir / SUMMARY_FILENAME).exists(),
        "remap_events": (run_dir / REMAP_EVENTS_FILENAME).exists(),
        "logs_dir": (run_dir / "logs").exists(),
        "hammer_request_trace": (
            run_dir / "logs" / "http-hammer-request-trace.jsonl"
        ).exists(),
        "hammer_quarantine_trace": (
            run_dir / "logs" / "broker-quarantine-events.jsonl"
        ).exists(),
        "kernel_netstat": (run_dir / "logs" / KERNEL_NETSTAT_FILENAME).exists(),
        "broker_request_traces": any(
            (run_dir / "logs").glob("broker-*-request-trace.jsonl")
        )
        if (run_dir / "logs").exists()
        else False,
        "broker_http_transport_traces": any(
            (run_dir / "logs").glob("broker-*-http-transport-trace.jsonl")
        )
        if (run_dir / "logs").exists()
        else False,
        "broker_batch_flush_traces": any(
            (run_dir / "logs").glob("broker-*-batch-flush-trace.jsonl")
        )
        if (run_dir / "logs").exists()
        else False,
    }


def _extract_client_totals(client_summary: object) -> dict[str, int | None]:
    if not isinstance(client_summary, Mapping):
        return {
            "successful_records": None,
            "successful_bytes": None,
        }
    totals = client_summary.get("totals")
    if not isinstance(totals, Mapping):
        return {
            "successful_records": None,
            "successful_bytes": None,
        }
    successful_records = totals.get("successful_records")
    successful_bytes = totals.get("successful_bytes")
    return {
        "successful_records": successful_records if isinstance(successful_records, int) else None,
        "successful_bytes": successful_bytes if isinstance(successful_bytes, int) else None,
    }


def _extract_client_failure_counts(client_summary: object) -> dict[str, int | None]:
    if not isinstance(client_summary, Mapping):
        return {
            "connect_error_count": None,
            "timeout_count": None,
            "remap_event_count": None,
            "unroutable_partition_count": None,
        }
    totals = client_summary.get("totals")
    if not isinstance(totals, Mapping):
        return {
            "connect_error_count": None,
            "timeout_count": None,
            "remap_event_count": None,
            "unroutable_partition_count": None,
        }
    extracted: dict[str, int | None] = {}
    for key in (
        "connect_error_count",
        "timeout_count",
        "remap_event_count",
        "unroutable_partition_count",
    ):
        value = totals.get(key)
        extracted[key] = value if isinstance(value, int) else None
    return extracted


def _read_jsonl_dicts(path: Path) -> list[dict[str, object]]:
    if not path.exists():
        return []
    payloads: list[dict[str, object]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        data = json.loads(stripped)
        if isinstance(data, dict):
            payloads.append(data)
    return payloads


def _count_values(entries: list[dict[str, object]], key: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for entry in entries:
        value = entry.get(key)
        if not isinstance(value, str) or value == "":
            continue
        counts[value] = counts.get(value, 0) + 1
    return dict(sorted(counts.items()))


def _summarize_quarantine_events(run_dir: Path) -> dict[str, object]:
    events = _read_jsonl_dicts(run_dir / "logs" / QUARANTINE_EVENTS_FILENAME)
    windows_ms = [
        unavailable_until_ms - occurred_at_ms
        for event in events
        if isinstance((occurred_at_ms := event.get("occurred_at_ms")), int)
        and isinstance((unavailable_until_ms := event.get("unavailable_until_ms")), int)
    ]
    return {
        "event_count": len(events),
        "by_broker": _count_values(events, "broker_id"),
        "by_reason": _count_values(events, "reason"),
        "by_error_kind": _count_values(events, "error_kind"),
        "by_error_type": _count_values(events, "error_type"),
        "first_occurred_at_ms": min(
            (value for event in events if isinstance((value := event.get("occurred_at_ms")), int)),
            default=None,
        ),
        "last_occurred_at_ms": max(
            (value for event in events if isinstance((value := event.get("occurred_at_ms")), int)),
            default=None,
        ),
        "max_unavailable_window_ms": max(windows_ms, default=None),
    }


def _summarize_broker_transport_errors(run_dir: Path) -> dict[str, object]:
    events: list[dict[str, object]] = []
    logs_dir = run_dir / "logs"
    if logs_dir.exists():
        for path in sorted(logs_dir.glob("broker-*-http-transport-trace.jsonl")):
            events.extend(_read_jsonl_dicts(path))
    return {
        "event_count": len(events),
        "by_broker": _count_values(events, "broker_id"),
        "by_stage": _count_values(events, "stage"),
        "by_error_kind": _count_values(events, "error_kind"),
        "by_error_type": _count_values(events, "error_type"),
        "with_request_id_count": sum(
            1
            for event in events
            if isinstance(event.get("request_id"), str) and event.get("request_id")
        ),
        "first_started_at_ms": min(
            (value for event in events if isinstance((value := event.get("started_at_ms")), int)),
            default=None,
        ),
        "last_ended_at_ms": max(
            (value for event in events if isinstance((value := event.get("ended_at_ms")), int)),
            default=None,
        ),
    }


def _summarize_kernel_netstat(run_dir: Path) -> dict[str, object]:
    entries = _read_jsonl_dicts(run_dir / "logs" / KERNEL_NETSTAT_FILENAME)
    first = entries[0] if entries else None
    last = entries[-1] if entries else None
    deltas: dict[str, int | None] = {}
    first_values: dict[str, int | None] = {}
    last_values: dict[str, int | None] = {}
    for group, counter in _KERNEL_COUNTERS_OF_INTEREST:
        key = f"{group}.{counter}"
        first_value = _kernel_counter_value(first, group, counter)
        last_value = _kernel_counter_value(last, group, counter)
        first_values[key] = first_value
        last_values[key] = last_value
        deltas[key] = (
            last_value - first_value
            if isinstance(first_value, int) and isinstance(last_value, int)
            else None
        )
    return {
        "sample_count": len(entries),
        "first_sampled_at_ms": None if first is None else first.get("sampled_at_ms"),
        "last_sampled_at_ms": None if last is None else last.get("sampled_at_ms"),
        "first": first_values,
        "last": last_values,
        "delta": deltas,
    }


def _kernel_counter_value(
    entry: Mapping[str, object] | None,
    group: str,
    counter: str,
) -> int | None:
    if not isinstance(entry, Mapping):
        return None
    raw_counters = entry.get("counters")
    if not isinstance(raw_counters, Mapping):
        return None
    raw_group = raw_counters.get(group)
    if not isinstance(raw_group, Mapping):
        return None
    value = raw_group.get(counter)
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _read_latest_jsonl_object(path: Path) -> dict[str, object] | None:
    if not path.exists():
        return None
    latest: dict[str, object] | None = None
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        payload = json.loads(stripped)
        if isinstance(payload, dict):
            latest = payload
    return latest


__all__ = [
    "CLIENT_30S_FILENAME",
    "CLIENT_SUMMARY_FILENAME",
    "METRICS_30S_FILENAME",
    "KERNEL_NETSTAT_FILENAME",
    "QUARANTINE_EVENTS_FILENAME",
    "REMAP_EVENTS_FILENAME",
    "SUMMARY_FILENAME",
    "aggregate_broker_totals",
    "aggregate_process_groups",
    "append_metrics_sample",
    "classify_process_kind",
    "collect_host_metrics",
    "collect_metrics",
    "collect_process_samples",
    "collect_sample",
    "diff_numeric_totals",
    "main",
    "parse_args",
    "read_metrics_samples",
    "write_summary",
]


if __name__ == "__main__":
    raise SystemExit(main())
