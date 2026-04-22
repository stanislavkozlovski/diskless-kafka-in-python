from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Sequence
import json
import math
import os
from pathlib import Path
import threading
import time
import uuid
from typing import Any


def _optional_env(*names: str) -> str | None:
    for name in names:
        value = os.environ.get(name)
        if value not in (None, ""):
            return value
    return None


def _require_str(value: str | None, *, name: str) -> str:
    if value is None:
        raise ValueError(f"{name} is required")
    stripped = value.strip()
    if not stripped:
        raise ValueError(f"{name} must not be empty")
    return stripped


def _percentile(sorted_values: Sequence[float], quantile: float) -> float | None:
    if not sorted_values:
        return None
    if len(sorted_values) == 1:
        return float(sorted_values[0])
    index = (len(sorted_values) - 1) * quantile
    lower = math.floor(index)
    upper = math.ceil(index)
    if lower == upper:
        return float(sorted_values[lower])
    fraction = index - lower
    return float(
        sorted_values[lower] * (1.0 - fraction) + sorted_values[upper] * fraction
    )


def _summarize_latencies(values: Sequence[float]) -> dict[str, float | int | None]:
    if not values:
        return {
            "count": 0,
            "min": None,
            "mean": None,
            "p50": None,
            "p95": None,
            "p99": None,
            "max": None,
        }
    ordered = sorted(float(value) for value in values)
    return {
        "count": len(ordered),
        "min": ordered[0],
        "mean": sum(ordered) / len(ordered),
        "p50": _percentile(ordered, 0.50),
        "p95": _percentile(ordered, 0.95),
        "p99": _percentile(ordered, 0.99),
        "max": ordered[-1],
    }


def _error_code(exc: Exception) -> str:
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        code = response.get("Error", {}).get("Code")
        if isinstance(code, str) and code:
            return code
    return exc.__class__.__name__


class _Stats:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._warmup_attempts = 0
        self._warmup_successes = 0
        self._warmup_failures = 0
        self._warmup_bytes = 0
        self._measured_attempts = 0
        self._measured_successes = 0
        self._measured_failures = 0
        self._measured_bytes = 0
        self._measured_latencies: list[float] = []
        self._error_counts: Counter[str] = Counter()

    def record_success(
        self,
        *,
        measured: bool,
        latency_seconds: float,
        size_bytes: int,
    ) -> None:
        with self._lock:
            if measured:
                self._measured_attempts += 1
                self._measured_successes += 1
                self._measured_bytes += size_bytes
                self._measured_latencies.append(latency_seconds)
            else:
                self._warmup_attempts += 1
                self._warmup_successes += 1
                self._warmup_bytes += size_bytes

    def record_failure(self, *, measured: bool, error_code: str) -> None:
        with self._lock:
            if measured:
                self._measured_attempts += 1
                self._measured_failures += 1
            else:
                self._warmup_attempts += 1
                self._warmup_failures += 1
            self._error_counts[error_code] += 1

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "warmup_attempts": self._warmup_attempts,
                "warmup_successes": self._warmup_successes,
                "warmup_failures": self._warmup_failures,
                "warmup_bytes": self._warmup_bytes,
                "measured_attempts": self._measured_attempts,
                "measured_successes": self._measured_successes,
                "measured_failures": self._measured_failures,
                "measured_bytes": self._measured_bytes,
                "measured_latencies": list(self._measured_latencies),
                "error_counts": dict(self._error_counts),
            }


def _build_s3_client(
    *,
    region_name: str,
    endpoint_url: str | None,
    access_key_id: str | None,
    secret_access_key: str | None,
    session_token: str | None,
    max_pool_connections: int,
) -> Any:
    try:
        import boto3
        from botocore.config import Config
    except ImportError as exc:  # pragma: no cover - runtime dependency
        raise RuntimeError("boto3 is required to run the S3 put probe") from exc

    return boto3.client(
        "s3",
        region_name=region_name,
        endpoint_url=endpoint_url,
        aws_access_key_id=access_key_id,
        aws_secret_access_key=secret_access_key,
        aws_session_token=session_token,
        config=Config(
            s3={"addressing_style": "path"},
            max_pool_connections=max_pool_connections,
        ),
    )


def _delete_prefix(
    *,
    bucket: str,
    prefix: str,
    region_name: str,
    endpoint_url: str | None,
    access_key_id: str | None,
    secret_access_key: str | None,
    session_token: str | None,
    max_pool_connections: int,
) -> int:
    client = _build_s3_client(
        region_name=region_name,
        endpoint_url=endpoint_url,
        access_key_id=access_key_id,
        secret_access_key=secret_access_key,
        session_token=session_token,
        max_pool_connections=max_pool_connections,
    )
    paginator = client.get_paginator("list_objects_v2")
    deleted = 0
    batch: list[dict[str, str]] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            key = item.get("Key")
            if not isinstance(key, str) or not key:
                continue
            batch.append({"Key": key})
            if len(batch) >= 1000:
                client.delete_objects(Bucket=bucket, Delete={"Objects": batch, "Quiet": True})
                deleted += len(batch)
                batch.clear()
    if batch:
        client.delete_objects(Bucket=bucket, Delete={"Objects": batch, "Quiet": True})
        deleted += len(batch)
    return deleted


def _worker(
    *,
    worker_index: int,
    bucket: str,
    prefix: str,
    payload: bytes,
    start_barrier: threading.Barrier,
    started_at: float,
    warmup_until: float,
    end_at: float,
    stats: _Stats,
    region_name: str,
    endpoint_url: str | None,
    access_key_id: str | None,
    secret_access_key: str | None,
    session_token: str | None,
    max_pool_connections: int,
) -> None:
    client = _build_s3_client(
        region_name=region_name,
        endpoint_url=endpoint_url,
        access_key_id=access_key_id,
        secret_access_key=secret_access_key,
        session_token=session_token,
        max_pool_connections=max_pool_connections,
    )
    counter = 0
    start_barrier.wait()
    while True:
        now = time.perf_counter()
        if now >= end_at:
            return
        measured = now >= warmup_until
        key = (
            f"{prefix}/worker-{worker_index:03d}/"
            f"{int((now - started_at) * 1000):012d}-{counter:08d}-{uuid.uuid4().hex}"
        )
        counter += 1
        started = time.perf_counter()
        try:
            client.put_object(Bucket=bucket, Key=key, Body=payload)
        except Exception as exc:
            stats.record_failure(measured=measured, error_code=_error_code(exc))
            continue
        latency_seconds = time.perf_counter() - started
        stats.record_success(
            measured=measured,
            latency_seconds=latency_seconds,
            size_bytes=len(payload),
        )


def _build_summary(
    *,
    bucket: str,
    prefix: str,
    region_name: str,
    endpoint_url: str | None,
    object_size_bytes: int,
    concurrency: int,
    warmup_seconds: int,
    duration_seconds: int,
    actual_elapsed_seconds: float,
    stats_snapshot: dict[str, Any],
    deleted_objects: int | None,
) -> dict[str, Any]:
    measured_bytes = int(stats_snapshot["measured_bytes"])
    measured_duration = float(duration_seconds)
    latencies = list(stats_snapshot["measured_latencies"])
    return {
        "bucket": bucket,
        "prefix": prefix,
        "region_name": region_name,
        "endpoint_url": endpoint_url,
        "object_size_bytes": object_size_bytes,
        "object_size_mib": object_size_bytes / (1024 * 1024),
        "concurrency": concurrency,
        "warmup_seconds": warmup_seconds,
        "duration_seconds": duration_seconds,
        "actual_elapsed_seconds": actual_elapsed_seconds,
        "warmup": {
            "attempts": int(stats_snapshot["warmup_attempts"]),
            "successes": int(stats_snapshot["warmup_successes"]),
            "failures": int(stats_snapshot["warmup_failures"]),
            "uploaded_bytes": int(stats_snapshot["warmup_bytes"]),
            "uploaded_mib": int(stats_snapshot["warmup_bytes"]) / (1024 * 1024),
        },
        "measured": {
            "attempts": int(stats_snapshot["measured_attempts"]),
            "successes": int(stats_snapshot["measured_successes"]),
            "failures": int(stats_snapshot["measured_failures"]),
            "uploaded_bytes": measured_bytes,
            "uploaded_mib": measured_bytes / (1024 * 1024),
            "objects_per_second": (
                int(stats_snapshot["measured_successes"]) / measured_duration
                if measured_duration > 0
                else None
            ),
            "mib_per_second": (
                (measured_bytes / (1024 * 1024)) / measured_duration
                if measured_duration > 0
                else None
            ),
            "latency_seconds": _summarize_latencies(latencies),
            "error_counts": dict(sorted(stats_snapshot["error_counts"].items())),
        },
        "cleanup": {
            "enabled": deleted_objects is not None,
            "deleted_objects": deleted_objects,
        },
    }


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Minimal standalone S3 PUT probe for raw upload latency and throughput."
    )
    parser.add_argument(
        "--bucket",
        default=_optional_env("LLOG_S3_BUCKET", "S3_BUCKET"),
        help="Target bucket. Defaults to LLOG_S3_BUCKET or S3_BUCKET.",
    )
    parser.add_argument(
        "--region",
        default=_optional_env("AWS_REGION", "AWS_DEFAULT_REGION", "S3_REGION", "LLOG_S3_REGION_NAME"),
        help="AWS region. Defaults to AWS_REGION, AWS_DEFAULT_REGION, S3_REGION, or LLOG_S3_REGION_NAME.",
    )
    parser.add_argument(
        "--endpoint-url",
        default=_optional_env("LLOG_S3_ENDPOINT_URL"),
        help="Optional custom S3 endpoint URL for S3-compatible storage.",
    )
    parser.add_argument(
        "--access-key-id",
        default=_optional_env("AWS_ACCESS_KEY_ID", "LLOG_S3_ACCESS_KEY_ID"),
        help="Optional access key id. Defaults to AWS_ACCESS_KEY_ID or LLOG_S3_ACCESS_KEY_ID.",
    )
    parser.add_argument(
        "--secret-access-key",
        default=_optional_env("AWS_SECRET_ACCESS_KEY", "LLOG_S3_SECRET_ACCESS_KEY"),
        help="Optional secret access key. Defaults to AWS_SECRET_ACCESS_KEY or LLOG_S3_SECRET_ACCESS_KEY.",
    )
    parser.add_argument(
        "--session-token",
        default=_optional_env("AWS_SESSION_TOKEN", "LLOG_S3_SESSION_TOKEN"),
        help="Optional session token.",
    )
    parser.add_argument(
        "--prefix",
        default=f"s3-put-probe-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}",
        help="Object key prefix to write under.",
    )
    parser.add_argument(
        "--object-size-bytes",
        type=int,
        default=16 * 1024 * 1024,
        help="Size of each uploaded object in bytes. Default matches the broker shared WAL target: 16 MiB.",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=4,
        help="Number of parallel uploader threads.",
    )
    parser.add_argument(
        "--warmup-seconds",
        type=int,
        default=15,
        help="Warmup duration. Uploads happen during warmup but do not count toward final latency stats.",
    )
    parser.add_argument(
        "--duration-seconds",
        type=int,
        default=60,
        help="Measured duration after warmup.",
    )
    parser.add_argument(
        "--cleanup",
        action="store_true",
        help="Delete all objects under the probe prefix after the run.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    bucket = _require_str(args.bucket, name="bucket")
    region_name = _require_str(args.region, name="region")
    if args.object_size_bytes <= 0:
        raise SystemExit("--object-size-bytes must be > 0")
    if args.concurrency <= 0:
        raise SystemExit("--concurrency must be > 0")
    if args.warmup_seconds < 0:
        raise SystemExit("--warmup-seconds must be >= 0")
    if args.duration_seconds <= 0:
        raise SystemExit("--duration-seconds must be > 0")

    max_pool_connections = max(8, args.concurrency * 2)
    preflight_client = _build_s3_client(
        region_name=region_name,
        endpoint_url=args.endpoint_url,
        access_key_id=args.access_key_id,
        secret_access_key=args.secret_access_key,
        session_token=args.session_token,
        max_pool_connections=max_pool_connections,
    )
    preflight_client.head_bucket(Bucket=bucket)

    payload = b"x" * args.object_size_bytes
    started_at = time.perf_counter()
    warmup_until = started_at + args.warmup_seconds
    end_at = warmup_until + args.duration_seconds
    stats = _Stats()
    barrier = threading.Barrier(args.concurrency)
    workers = [
        threading.Thread(
            target=_worker,
            kwargs={
                "worker_index": index,
                "bucket": bucket,
                "prefix": args.prefix,
                "payload": payload,
                "start_barrier": barrier,
                "started_at": started_at,
                "warmup_until": warmup_until,
                "end_at": end_at,
                "stats": stats,
                "region_name": region_name,
                "endpoint_url": args.endpoint_url,
                "access_key_id": args.access_key_id,
                "secret_access_key": args.secret_access_key,
                "session_token": args.session_token,
                "max_pool_connections": max_pool_connections,
            },
            name=f"s3-put-probe-{index:03d}",
            daemon=True,
        )
        for index in range(args.concurrency)
    ]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()

    deleted_objects: int | None = None
    if args.cleanup:
        deleted_objects = _delete_prefix(
            bucket=bucket,
            prefix=args.prefix,
            region_name=region_name,
            endpoint_url=args.endpoint_url,
            access_key_id=args.access_key_id,
            secret_access_key=args.secret_access_key,
            session_token=args.session_token,
            max_pool_connections=max_pool_connections,
        )

    summary = _build_summary(
        bucket=bucket,
        prefix=args.prefix,
        region_name=region_name,
        endpoint_url=args.endpoint_url,
        object_size_bytes=args.object_size_bytes,
        concurrency=args.concurrency,
        warmup_seconds=args.warmup_seconds,
        duration_seconds=args.duration_seconds,
        actual_elapsed_seconds=time.perf_counter() - started_at,
        stats_snapshot=stats.snapshot(),
        deleted_objects=deleted_objects,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
