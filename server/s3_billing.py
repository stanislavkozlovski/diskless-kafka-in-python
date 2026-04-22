from __future__ import annotations

import os
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable

from .leaderless_log_common import S3ClientConfig, resolve_s3_client_config

DEFAULT_BUCKET_USAGE_REFRESH_INTERVAL_SECONDS = 300
_DECIMAL_GB = 1_000_000_000


@dataclass(frozen=True)
class S3PricingModel:
    identifier: str
    storage_usd_per_gb_month: float
    put_usd_per_1000: float
    get_usd_per_1000: float


DEFAULT_S3_PRICING_MODEL = S3PricingModel(
    identifier="aws-s3-standard-us-east-1-2026-04-12",
    storage_usd_per_gb_month=0.023,
    put_usd_per_1000=0.005,
    get_usd_per_1000=0.0004,
)


@dataclass(frozen=True)
class S3BucketUsageSnapshot:
    object_count: int
    stored_bytes: int
    stored_gb: float
    estimated_monthly_storage_cost_usd: float


@dataclass(frozen=True)
class S3BucketUsageRefreshResult:
    refreshed: bool
    refreshed_at_ms: int | None = None
    success: bool | None = None
    snapshot: S3BucketUsageSnapshot | None = None
    error: str | None = None


def bytes_to_decimal_gb(stored_bytes: int) -> float:
    return float(stored_bytes) / float(_DECIMAL_GB)


def estimate_monthly_storage_cost_usd(
    stored_bytes: int,
    *,
    pricing: S3PricingModel = DEFAULT_S3_PRICING_MODEL,
) -> float:
    return bytes_to_decimal_gb(stored_bytes) * pricing.storage_usd_per_gb_month


def estimate_request_cost_usd(
    *,
    put_like_requests: int,
    get_like_requests: int,
    pricing: S3PricingModel = DEFAULT_S3_PRICING_MODEL,
) -> float:
    return (
        (float(put_like_requests) * pricing.put_usd_per_1000 / 1000.0)
        + (float(get_like_requests) * pricing.get_usd_per_1000 / 1000.0)
    )


def scan_bucket_prefix_usage(
    client: Any,
    *,
    bucket: str,
    prefix: str,
    pricing: S3PricingModel = DEFAULT_S3_PRICING_MODEL,
    operation_observer: Callable[[str, str, float], None] | None = None,
) -> S3BucketUsageSnapshot:
    normalized_prefix = prefix.strip("/")
    if normalized_prefix:
        normalized_prefix = f"{normalized_prefix}/"

    object_count = 0
    stored_bytes = 0
    continuation_token: str | None = None
    while True:
        request: dict[str, Any] = {
            "Bucket": bucket,
            "Prefix": normalized_prefix,
        }
        if continuation_token is not None:
            request["ContinuationToken"] = continuation_token

        started = time.perf_counter()
        result = "success"
        try:
            response = client.list_objects_v2(**request)
        except Exception:
            result = "error"
            raise
        finally:
            if operation_observer is not None:
                operation_observer("list", result, time.perf_counter() - started)

        contents = response.get("Contents", [])
        if isinstance(contents, list):
            object_count += len(contents)
            for item in contents:
                if not isinstance(item, dict):
                    continue
                size = item.get("Size")
                if isinstance(size, int):
                    stored_bytes += size

        if not response.get("IsTruncated"):
            break
        next_token = response.get("NextContinuationToken")
        if not isinstance(next_token, str) or next_token == "":
            break
        continuation_token = next_token

    return S3BucketUsageSnapshot(
        object_count=object_count,
        stored_bytes=stored_bytes,
        stored_gb=bytes_to_decimal_gb(stored_bytes),
        estimated_monthly_storage_cost_usd=estimate_monthly_storage_cost_usd(
            stored_bytes,
            pricing=pricing,
        ),
    )


class S3BucketUsageRefresher:
    def __init__(
        self,
        *,
        client: Any,
        bucket: str,
        prefix: str,
        pricing: S3PricingModel = DEFAULT_S3_PRICING_MODEL,
        refresh_interval_seconds: int = DEFAULT_BUCKET_USAGE_REFRESH_INTERVAL_SECONDS,
        result_callback: Callable[[S3BucketUsageRefreshResult], None] | None = None,
        operation_observer: Callable[[str, str, float], None] | None = None,
    ) -> None:
        self._client = client
        self._bucket = bucket
        self._prefix = prefix
        self._pricing = pricing
        self._refresh_interval_seconds = refresh_interval_seconds
        self._result_callback = result_callback
        self._operation_observer = operation_observer
        self._lock = threading.Lock()
        self._last_refresh_at_ms: int | None = None
        self._refresh_in_progress = False

    @property
    def refresh_interval_seconds(self) -> int:
        return self._refresh_interval_seconds

    def refresh_now(self) -> S3BucketUsageRefreshResult:
        refresh_started_at_ms = self._begin_refresh(force=True)
        if refresh_started_at_ms is None:
            return S3BucketUsageRefreshResult(refreshed=False)
        return self._perform_refresh(refresh_started_at_ms)

    def schedule_refresh_if_stale(self) -> bool:
        refresh_started_at_ms = self._begin_refresh(force=False)
        if refresh_started_at_ms is None:
            return False
        thread = threading.Thread(
            target=self._perform_refresh,
            args=(refresh_started_at_ms,),
            daemon=True,
            name="s3-bucket-usage-refresh",
        )
        thread.start()
        return True

    def _begin_refresh(self, *, force: bool) -> int | None:
        with self._lock:
            now_ms = _now_ms()
            if self._refresh_in_progress:
                return None
            if not force and self._last_refresh_at_ms is not None:
                if (now_ms - self._last_refresh_at_ms) < (self._refresh_interval_seconds * 1000):
                    return None

            self._last_refresh_at_ms = now_ms
            self._refresh_in_progress = True
            return now_ms

    def _perform_refresh(self, refresh_started_at_ms: int) -> S3BucketUsageRefreshResult:
        try:
            try:
                snapshot = scan_bucket_prefix_usage(
                    self._client,
                    bucket=self._bucket,
                    prefix=self._prefix,
                    pricing=self._pricing,
                    operation_observer=self._operation_observer,
                )
            except Exception as exc:
                result = S3BucketUsageRefreshResult(
                    refreshed=True,
                    refreshed_at_ms=refresh_started_at_ms,
                    success=False,
                    error=str(exc),
                )
            else:
                result = S3BucketUsageRefreshResult(
                    refreshed=True,
                    refreshed_at_ms=refresh_started_at_ms,
                    success=True,
                    snapshot=snapshot,
                )
            if self._result_callback is not None:
                self._result_callback(result)
            return result
        finally:
            with self._lock:
                self._refresh_in_progress = False


def build_bucket_usage_refresher_from_env(
    *,
    refresh_interval_seconds: int = DEFAULT_BUCKET_USAGE_REFRESH_INTERVAL_SECONDS,
    result_callback: Callable[[S3BucketUsageRefreshResult], None] | None = None,
    operation_observer: Callable[[str, str, float], None] | None = None,
) -> S3BucketUsageRefresher:
    resolved_bucket = _require_env("LLOG_S3_BUCKET")
    resolved_root_prefix = os.environ.get("LLOG_ROOT_PREFIX", "llog")
    resolved_config = resolve_s3_client_config(
        endpoint_url=_optional_env("LLOG_S3_ENDPOINT_URL"),
        region_name=(
            _optional_env(
                "LLOG_S3_REGION_NAME",
                "AWS_REGION",
                "AWS_DEFAULT_REGION",
            )
            or "us-east-1"
        ),
        access_key_id=_optional_env("LLOG_S3_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"),
        secret_access_key=_optional_env(
            "LLOG_S3_SECRET_ACCESS_KEY",
            "AWS_SECRET_ACCESS_KEY",
        ),
        session_token=_optional_env("LLOG_S3_SESSION_TOKEN", "AWS_SESSION_TOKEN"),
    )
    return S3BucketUsageRefresher(
        client=_build_client(resolved_config),
        bucket=resolved_bucket,
        prefix=resolved_root_prefix,
        refresh_interval_seconds=refresh_interval_seconds,
        result_callback=result_callback,
        operation_observer=operation_observer,
    )


def _build_client(config: S3ClientConfig) -> Any:
    try:
        import boto3
        from botocore.config import Config
    except ImportError as exc:  # pragma: no cover - depends on runtime env
        raise RuntimeError("boto3 is required for S3 billing scans") from exc

    return boto3.client(
        "s3",
        endpoint_url=config.endpoint_url,
        region_name=config.region_name,
        aws_access_key_id=config.access_key_id,
        aws_secret_access_key=config.secret_access_key,
        aws_session_token=config.session_token,
        config=Config(s3={"addressing_style": "path"}),
    )


def _optional_env(*names: str) -> str | None:
    for name in names:
        value = os.environ.get(name)
        if value not in (None, ""):
            return value
    return None


def _require_env(*names: str) -> str:
    value = _optional_env(*names)
    if value is None:
        raise ValueError(f"missing required environment variable, expected one of: {names}")
    return value


def _now_ms() -> int:
    return int(time.time() * 1000)


__all__ = [
    "DEFAULT_BUCKET_USAGE_REFRESH_INTERVAL_SECONDS",
    "DEFAULT_S3_PRICING_MODEL",
    "S3BucketUsageRefreshResult",
    "S3BucketUsageRefresher",
    "S3BucketUsageSnapshot",
    "S3PricingModel",
    "build_bucket_usage_refresher_from_env",
    "bytes_to_decimal_gb",
    "estimate_monthly_storage_cost_usd",
    "estimate_request_cost_usd",
    "scan_bucket_prefix_usage",
]
