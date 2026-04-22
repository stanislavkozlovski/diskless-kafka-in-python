from __future__ import annotations

import json
import math
import os
import struct
import threading
import time
import uuid
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import oxia
import oxia.ex

from .leaderless_log_common import (
    BATCH_SHARED_MAGIC as _BATCH_SHARED_MAGIC,
    CompactionCursorRecord,
    ControlRecord,
    EntryType,
    LogState,
    PendingAppend,
    S3ClientConfig,
    S3ObjectStoreConfig,
    TopicPartition,
    TopicPartitionPaths,
    WalIndexEntry,
    encode_batch_payloads,
    json_bytes,
    json_loads,
    normalize_payload,
    partition_discovery_secondary_indexes,
    resolve_s3_object_store_config,
    shared_wal_s3_key,
)
from .leaderless_log_metrics import LeaderlessLogMetrics

DEFAULT_BATCH_MAX_BYTES = 8 * 1024 * 1024
DEFAULT_BATCH_MAX_DELAY_MS = 500
DEFAULT_BATCH_MAX_BUFFER_BYTES = DEFAULT_BATCH_MAX_BYTES * 4
DEFAULT_BATCH_UPLOAD_PARALLELISM = 2

DEFAULT_WRITER_METADATA_PARALLELISM = 1
MAX_WRITER_METADATA_PARALLELISM = 256


class LeaderlessLogWriterError(Exception):
    pass


class PartitionNotInitialized(LeaderlessLogWriterError):
    pass


class LogPartitionFenced(LeaderlessLogWriterError):
    pass


class InconsistentIndexEntry(LeaderlessLogWriterError):
    pass


class InvalidControlRecord(LeaderlessLogWriterError):
    pass


class BackPressureRejected(LeaderlessLogWriterError):
    pass


class FlushTraceWriter:
    def __init__(self, path: str | os.PathLike[str]) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = self._path.open("a", encoding="utf-8")
        self._lock = threading.Lock()
        self._closed = False

    def write(self, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        with self._lock:
            self._handle.write(body + "\n")
            self._handle.flush()

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._handle.close()
            self._closed = True


_LINUX_MEMINFO_TRACE_KEYS = frozenset(("Dirty", "Writeback", "WritebackTmp"))
_LINUX_VMSTAT_TRACE_KEYS = frozenset(
    (
        "nr_dirty",
        "nr_writeback",
        "nr_writeback_temp",
        "nr_dirtied",
        "nr_written",
        "nr_dirty_threshold",
        "nr_dirty_background_threshold",
    )
)


def _capture_linux_writeback_snapshot() -> dict[str, int] | None:
    meminfo_path = Path("/proc/meminfo")
    vmstat_path = Path("/proc/vmstat")
    if not meminfo_path.exists() or not vmstat_path.exists():
        return None

    try:
        snapshot: dict[str, int] = {
            "sampled_at_ms": int(time.time() * 1000),
        }
        for line in meminfo_path.read_text(encoding="utf-8").splitlines():
            key, _, rest = line.partition(":")
            if key not in _LINUX_MEMINFO_TRACE_KEYS:
                continue
            parts = rest.strip().split()
            if not parts:
                continue
            try:
                snapshot[f"memory_{key.lower()}_bytes"] = int(parts[0]) * 1024
            except ValueError:
                continue
        for line in vmstat_path.read_text(encoding="utf-8").splitlines():
            key, _, raw_value = line.partition(" ")
            if key not in _LINUX_VMSTAT_TRACE_KEYS:
                continue
            try:
                snapshot[f"vmstat_{key}"] = int(raw_value.strip())
            except ValueError:
                continue
        return snapshot
    except OSError:
        return None


class WalBlobStore(Protocol):
    def put_bytes(self, key: str, data: bytes) -> str: ...

    def put_bytes_with_trace(self, key: str, data: bytes) -> tuple[str, dict[str, Any]]: ...


class SharedAppendGroupLike(Protocol):
    topic: str
    partition: int
    payloads: list[bytes]


class TailCacheWriter(Protocol):
    def append_records(
        self,
        topic: str,
        partition: int,
        start_offset: int,
        payloads: list[bytes],
    ) -> None: ...


class S3WalBlobStore:
    def __init__(
        self,
        bucket: str | None = None,
        *,
        config: S3ObjectStoreConfig | None = None,
        client: Any | None = None,
        endpoint_url: str | None = None,
        region_name: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
        session_token: str | None = None,
        metrics: LeaderlessLogMetrics | None = None,
    ) -> None:
        resolved = resolve_s3_object_store_config(
            bucket,
            config,
            endpoint_url=endpoint_url,
            region_name=region_name,
            access_key_id=access_key_id,
            secret_access_key=secret_access_key,
            session_token=session_token,
        )
        self._bucket = resolved.bucket
        self._client = client or self._build_client(resolved.client)
        self._metrics = metrics
        self._put_traces: deque[dict[str, Any]] = deque()
        self._last_put_trace_lock = threading.Lock()

    @staticmethod
    def _build_client(config: S3ClientConfig) -> Any:
        try:
            import boto3
            from botocore.config import Config
        except ImportError as exc:  # pragma: no cover - depends on runtime env
            raise LeaderlessLogWriterError(
                "boto3 is required for the default S3 WAL store"
            ) from exc

        return boto3.client(
            "s3",
            endpoint_url=config.endpoint_url,
            region_name=config.region_name,
            aws_access_key_id=config.access_key_id,
            aws_secret_access_key=config.secret_access_key,
            aws_session_token=config.session_token,
            config=Config(s3={"addressing_style": "path"}),
        )

    def object_uri(self, key: str) -> str:
        return f"s3://{self._bucket}/{key}"

    def put_bytes(self, key: str, data: bytes) -> str:
        uri, _ = self.put_bytes_with_trace(key, data)
        return uri

    def put_bytes_with_trace(self, key: str, data: bytes) -> tuple[str, dict[str, Any]]:
        snapshot_before = _capture_linux_writeback_snapshot()
        started = time.perf_counter()
        result = "success"
        trace: dict[str, Any] | None = None
        try:
            self._client.put_object(Bucket=self._bucket, Key=key, Body=data)
            uri = self.object_uri(key)
        except Exception:
            result = "error"
            raise
        finally:
            duration_seconds = time.perf_counter() - started
            snapshot_after = _capture_linux_writeback_snapshot()
            trace = {
                "duration_seconds": duration_seconds,
                "key": key,
                "result": result,
                "size_bytes": len(data),
                "system_after": snapshot_after,
                "system_before": snapshot_before,
            }
            with self._last_put_trace_lock:
                self._put_traces.append(trace)
            if self._metrics is not None:
                self._metrics.observe_s3_operation(
                    operation="put",
                    result=result,
                    duration_seconds=duration_seconds,
                    size_bytes=len(data),
                )
        return uri, trace

    def consume_last_put_trace(self) -> dict[str, Any] | None:
        with self._last_put_trace_lock:
            if not self._put_traces:
                return None
            payload = self._put_traces.popleft()
            return payload


@dataclass(frozen=True)
class SharedAppendGroup:
    topic: str
    partition: int
    payloads: list[bytes]


@dataclass(frozen=True)
class _PreparedSharedAppendGroup:
    input_index: int
    tp: TopicPartition
    payloads: list[bytes]

    @property
    def msg_count(self) -> int:
        return len(self.payloads)


@dataclass(frozen=True)
class _SharedWalBodyLayout:
    input_index: int
    tp: TopicPartition
    msg_count: int
    encoding: str
    body_offset: int
    body_length: int


@dataclass(frozen=True)
class AppendResult:
    topic: str
    partition: int
    start_offset: int
    end_offset: int
    count: int
    index_key: str
    wal_uri: str


@dataclass(frozen=True)
class _PreparedSharedAppend:
    prepared_groups: list[_PreparedSharedAppendGroup]
    layouts: list[_SharedWalBodyLayout]
    created_at_ms: int
    blob_id: str
    blob: bytes
    payload_bytes: int
    trace_accumulator: "_AppendTraceAccumulator"


@dataclass(frozen=True)
class _UploadedSharedAppend:
    prepared_groups: list[_PreparedSharedAppendGroup]
    layouts: list[_SharedWalBodyLayout]
    created_at_ms: int
    blob_id: str
    wal_uri: str
    payload_bytes: int
    blob_bytes: int
    trace_accumulator: "_AppendTraceAccumulator"
    wal_put_trace: dict[str, Any] | None


class LeaderlessLogWriter:
    """Writer for the leaderless log.

    Crash-recovery protocol (pending appends):
        Every append goes through a "pending" phase in the control record.
        Reserving offsets atomically writes a PendingAppend into the control
        record via a CAS. If the writer crashes between reserving offsets and
        clearing the pending record, the next writer (or fence/unfence
        operation) to touch that partition will find it, materialize its index
        entry (making the data readable), and clear it. This guarantees that
        any reserved offset range eventually appears in the index — offsets
        are never lost.
    """

    def __init__(
        self,
        service_address: str,
        namespace: str = "default",
        root_prefix: str = "llog",
        session_timeout_ms: int = 30_000,
        client_identifier: str | None = None,
        wal_store: WalBlobStore | None = None,
        s3_config: S3ObjectStoreConfig | None = None,
        s3_bucket: str | None = None,
        s3_endpoint_url: str | None = None,
        s3_region_name: str | None = None,
        s3_access_key_id: str | None = None,
        s3_secret_access_key: str | None = None,
        s3_session_token: str | None = None,
        metrics: LeaderlessLogMetrics | None = None,
        metadata_parallelism: int = DEFAULT_WRITER_METADATA_PARALLELISM,
    ) -> None:
        self._client = oxia.Client(
            service_address,
            namespace=namespace,
            session_timeout_ms=session_timeout_ms,
            client_identifier=client_identifier,
        )
        self._root_prefix = root_prefix.rstrip("/")
        self._metrics = metrics
        self._metadata_parallelism = self._coerce_metadata_parallelism(metadata_parallelism)
        self._metadata_executor: ThreadPoolExecutor | None = None
        self._last_append_trace: dict[str, Any] | None = None
        self._last_append_trace_lock = threading.Lock()
        if self._metadata_parallelism > 1:
            self._metadata_executor = ThreadPoolExecutor(
                max_workers=self._metadata_parallelism,
                thread_name_prefix="llog-writer-metadata",
            )
        if metrics is not None:
            metrics.configure_writer_metadata_parallelism(self._metadata_parallelism)
        if wal_store is not None:
            self._wal_store = wal_store
        elif s3_config is not None:
            if any(
                value is not None
                for value in (
                    s3_bucket,
                    s3_endpoint_url,
                    s3_region_name,
                    s3_access_key_id,
                    s3_secret_access_key,
                    s3_session_token,
                )
            ):
                self._wal_store = S3WalBlobStore(
                    s3_bucket,
                    config=s3_config,
                    endpoint_url=s3_endpoint_url,
                    region_name=s3_region_name,
                    access_key_id=s3_access_key_id,
                    secret_access_key=s3_secret_access_key,
                    session_token=s3_session_token,
                    metrics=metrics,
                )
            else:
                self._wal_store = S3WalBlobStore(config=s3_config, metrics=metrics)
        elif s3_bucket is not None:
            self._wal_store = S3WalBlobStore(
                s3_bucket,
                endpoint_url=s3_endpoint_url,
                region_name=s3_region_name,
                access_key_id=s3_access_key_id,
                secret_access_key=s3_secret_access_key,
                session_token=s3_session_token,
                metrics=metrics,
            )
        else:
            raise ValueError("either wal_store or s3_bucket must be provided")

    @classmethod
    def from_env(
        cls,
        *,
        service_address: str | None = None,
        namespace: str | None = None,
        root_prefix: str | None = None,
        session_timeout_ms: int | None = None,
        client_identifier: str | None = None,
        wal_store: WalBlobStore | None = None,
        metrics: LeaderlessLogMetrics | None = None,
        metadata_parallelism: int | None = None,
    ) -> "LeaderlessLogWriter":
        resolved_service_address = service_address or cls._require_env(
            "LLOG_OXIA_SERVICE_ADDRESS"
        )
        resolved_namespace = namespace or os.environ.get("LLOG_OXIA_NAMESPACE", "default")
        resolved_root_prefix = root_prefix or os.environ.get("LLOG_ROOT_PREFIX", "llog")
        resolved_session_timeout_ms = (
            session_timeout_ms
            if session_timeout_ms is not None
            else int(os.environ.get("LLOG_OXIA_SESSION_TIMEOUT_MS", "30000"))
        )
        resolved_client_identifier = client_identifier or os.environ.get(
            "LLOG_CLIENT_IDENTIFIER"
        )
        resolved_metadata_parallelism = (
            metadata_parallelism
            if metadata_parallelism is not None
            else int(
                os.environ.get(
                    "LLOG_WRITER_METADATA_PARALLELISM",
                    str(DEFAULT_WRITER_METADATA_PARALLELISM),
                )
            )
        )

        if wal_store is not None:
            return cls(
                resolved_service_address,
                namespace=resolved_namespace,
                root_prefix=resolved_root_prefix,
                session_timeout_ms=resolved_session_timeout_ms,
                client_identifier=resolved_client_identifier,
                wal_store=wal_store,
                metrics=metrics,
                metadata_parallelism=resolved_metadata_parallelism,
            )

        resolved_s3_bucket = cls._require_env("LLOG_S3_BUCKET")
        resolved_s3_endpoint_url = cls._optional_env("LLOG_S3_ENDPOINT_URL")
        resolved_s3_region_name = cls._optional_env(
            "LLOG_S3_REGION_NAME",
            "AWS_REGION",
            "AWS_DEFAULT_REGION",
        ) or "us-east-1"
        resolved_s3_access_key_id = cls._optional_env(
            "LLOG_S3_ACCESS_KEY_ID",
            "AWS_ACCESS_KEY_ID",
        )
        resolved_s3_secret_access_key = cls._optional_env(
            "LLOG_S3_SECRET_ACCESS_KEY",
            "AWS_SECRET_ACCESS_KEY",
        )
        resolved_s3_session_token = cls._optional_env(
            "LLOG_S3_SESSION_TOKEN",
            "AWS_SESSION_TOKEN",
        )
        resolved_s3_config = S3ObjectStoreConfig(
            bucket=resolved_s3_bucket,
            client=S3ClientConfig(
                endpoint_url=resolved_s3_endpoint_url,
                region_name=resolved_s3_region_name,
                access_key_id=resolved_s3_access_key_id,
                secret_access_key=resolved_s3_secret_access_key,
                session_token=resolved_s3_session_token,
            ),
        )

        return cls(
            resolved_service_address,
            namespace=resolved_namespace,
            root_prefix=resolved_root_prefix,
            session_timeout_ms=resolved_session_timeout_ms,
            client_identifier=resolved_client_identifier,
            s3_config=resolved_s3_config,
            metrics=metrics,
            metadata_parallelism=resolved_metadata_parallelism,
        )

    def __enter__(self) -> "LeaderlessLogWriter":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def close(self) -> None:
        executor = self._metadata_executor
        if executor is not None:
            self._metadata_executor = None
            executor.shutdown(wait=True)
        self._client.close()

    @property
    def metadata_parallelism(self) -> int:
        return self._metadata_parallelism

    def consume_last_append_trace(self) -> dict[str, Any] | None:
        with self._last_append_trace_lock:
            payload = self._last_append_trace
            self._last_append_trace = None
            return payload

    @staticmethod
    def _coerce_metadata_parallelism(value: int) -> int:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError("metadata_parallelism must be a positive integer")
        if value < 1:
            raise ValueError("metadata_parallelism must be >= 1")
        if value > MAX_WRITER_METADATA_PARALLELISM:
            raise ValueError(
                f"metadata_parallelism must be <= {MAX_WRITER_METADATA_PARALLELISM}"
            )
        return value

    def initialize_partition(self, topic: str, partition: int) -> None:
        tp = self._tp(topic, partition)
        paths = self._paths(tp)
        control = ControlRecord(
            log_state=LogState.OPEN,
            sequence_counter=1,
            pending=None,
        )
        cursor = CompactionCursorRecord(offset=1)
        self._create_if_missing(
            paths.control_key,
            control.to_dict(),
            tp,
            secondary_indexes=partition_discovery_secondary_indexes(self._root_prefix, tp),
        )
        self._create_if_missing(paths.compaction_cursor_key, cursor.to_dict(), tp)

    def append_shared(
        self,
        groups: list[SharedAppendGroupLike],
    ) -> list[AppendResult | Exception]:
        prepared = self.prepare_shared_upload(groups)
        try:
            uploaded = self.upload_prepared_shared(prepared)
        except Exception as exc:
            self._set_last_append_trace(
                result="error",
                prepared_groups=prepared.prepared_groups,
                payload_bytes=prepared.payload_bytes,
                blob_bytes=None,
                trace_accumulator=prepared.trace_accumulator,
                wal_put_trace=None,
            )
            return [exc for _ in prepared.prepared_groups]
        return self.commit_uploaded_shared(uploaded)

    def prepare_shared_upload(
        self,
        groups: list[SharedAppendGroupLike],
    ) -> _PreparedSharedAppend:
        prepared_groups = self._prepare_shared_groups(groups)
        trace_accumulator = _AppendTraceAccumulator()
        payload_bytes = sum(
            len(payload)
            for group in prepared_groups
            for payload in group.payloads
        )
        if self._metrics is not None:
            self._metrics.observe_writer_append_shared(
                group_count=len(prepared_groups),
                record_count=sum(group.msg_count for group in prepared_groups),
                payload_bytes=payload_bytes,
            )
        created_at_ms = self._now_ms()
        blob_id = uuid.uuid4().hex

        started = time.perf_counter()
        result = "success"
        try:
            blob, layouts = self._encode_shared_blob(
                prepared_groups,
                created_at_ms=created_at_ms,
            )
        except Exception:
            result = "error"
            raise
        finally:
            duration_seconds = time.perf_counter() - started
            trace_accumulator.observe(
                stage="encode_shared_blob",
                result=result,
                duration_seconds=duration_seconds,
            )
            self._observe_writer_stage(
                stage="encode_shared_blob",
                result=result,
                duration_seconds=duration_seconds,
            )
        if self._metrics is not None:
            self._metrics.observe_shared_wal_blob_bytes(len(blob))
        return _PreparedSharedAppend(
            prepared_groups=prepared_groups,
            layouts=layouts,
            created_at_ms=created_at_ms,
            blob_id=blob_id,
            blob=blob,
            payload_bytes=payload_bytes,
            trace_accumulator=trace_accumulator,
        )

    def upload_prepared_shared(
        self,
        prepared: _PreparedSharedAppend,
    ) -> _UploadedSharedAppend:
        started = time.perf_counter()
        result = "success"
        wal_put_trace: dict[str, Any] | None = None
        try:
            wal_uri, wal_put_trace = self._write_shared_wal_blob_with_trace(
                prepared.blob_id,
                prepared.blob,
            )
        except Exception:
            result = "error"
            raise
        finally:
            duration_seconds = time.perf_counter() - started
            prepared.trace_accumulator.observe(
                stage="write_shared_wal_blob",
                result=result,
                duration_seconds=duration_seconds,
            )
            self._observe_writer_stage(
                stage="write_shared_wal_blob",
                result=result,
                duration_seconds=duration_seconds,
            )
        return _UploadedSharedAppend(
            prepared_groups=prepared.prepared_groups,
            layouts=prepared.layouts,
            created_at_ms=prepared.created_at_ms,
            blob_id=prepared.blob_id,
            wal_uri=wal_uri,
            payload_bytes=prepared.payload_bytes,
            blob_bytes=len(prepared.blob),
            trace_accumulator=prepared.trace_accumulator,
            wal_put_trace=wal_put_trace,
        )

    def commit_uploaded_shared(
        self,
        uploaded: _UploadedSharedAppend,
    ) -> list[AppendResult | Exception]:
        prepared_groups = uploaded.prepared_groups
        outcomes: list[AppendResult | Exception | None] = [None] * len(prepared_groups)
        metadata_started = time.perf_counter()
        metadata_result = "error"
        try:
            executor = self._metadata_executor
            if executor is None or len(prepared_groups) <= 1:
                for prepared, layout in zip(prepared_groups, uploaded.layouts):
                    outcome = self._commit_prepared_group(
                        prepared,
                        layout,
                        blob_id=uploaded.blob_id,
                        wal_uri=uploaded.wal_uri,
                        created_at_ms=uploaded.created_at_ms,
                        trace_accumulator=uploaded.trace_accumulator,
                    )
                    outcomes[prepared.input_index] = outcome
            else:
                futures = [
                    executor.submit(
                        self._commit_prepared_group,
                        prepared,
                        layout,
                        blob_id=uploaded.blob_id,
                        wal_uri=uploaded.wal_uri,
                        created_at_ms=uploaded.created_at_ms,
                        trace_accumulator=uploaded.trace_accumulator,
                    )
                    for prepared, layout in zip(prepared_groups, uploaded.layouts)
                ]
                for prepared, future in zip(prepared_groups, futures):
                    try:
                        outcome = future.result()
                    except Exception as exc:
                        outcome = exc
                    outcomes[prepared.input_index] = outcome
            success_count = sum(
                1 for outcome in outcomes if isinstance(outcome, AppendResult)
            )
            if success_count == len(outcomes):
                metadata_result = "success"
            elif success_count == 0:
                metadata_result = "error"
            else:
                metadata_result = "partial_error"
        finally:
            metadata_duration_seconds = time.perf_counter() - metadata_started
            self._observe_writer_batch_oxia_write(
                result=metadata_result,
                duration_seconds=metadata_duration_seconds,
            )
            uploaded.trace_accumulator.observe(
                stage="metadata_loop",
                result=metadata_result,
                duration_seconds=metadata_duration_seconds,
            )
            self._observe_writer_stage(
                stage="metadata_loop",
                result=metadata_result,
                duration_seconds=metadata_duration_seconds,
            )

        self._set_last_append_trace(
            result=metadata_result,
            prepared_groups=prepared_groups,
            payload_bytes=uploaded.payload_bytes,
            blob_bytes=uploaded.blob_bytes,
            trace_accumulator=uploaded.trace_accumulator,
            wal_put_trace=uploaded.wal_put_trace,
        )
        return [outcome for outcome in outcomes if outcome is not None]

    def _set_last_append_trace(
        self,
        *,
        result: str,
        prepared_groups: list["_PreparedSharedAppendGroup"],
        payload_bytes: int,
        blob_bytes: int | None,
        trace_accumulator: _AppendTraceAccumulator,
        wal_put_trace: dict[str, Any] | None = None,
    ) -> None:
        payload = {
            "blob_bytes": blob_bytes,
            "group_count": len(prepared_groups),
            "groups": [
                {
                    "payload_bytes": sum(len(payload) for payload in prepared.payloads),
                    "partition": prepared.tp.partition,
                    "record_count": prepared.msg_count,
                    "topic": prepared.tp.topic,
                }
                for prepared in prepared_groups
            ],
            "metadata_parallelism": self._metadata_parallelism,
            "payload_bytes": payload_bytes,
            "record_count": sum(prepared.msg_count for prepared in prepared_groups),
            "result": result,
        }
        payload.update(trace_accumulator.snapshot())
        if wal_put_trace is not None:
            payload["wal_put"] = wal_put_trace
        with self._last_append_trace_lock:
            self._last_append_trace = payload

    def _commit_prepared_group(
        self,
        prepared: "_PreparedSharedAppendGroup",
        layout: "_SharedWalBodyLayout",
        *,
        blob_id: str,
        wal_uri: str,
        created_at_ms: int,
        trace_accumulator: _AppendTraceAccumulator | None = None,
    ) -> "AppendResult | Exception":
        try:
            started = time.perf_counter()
            result = "success"
            try:
                pending = self._reserve_offsets(
                    prepared.tp,
                    blob_id,
                    wal_uri,
                    prepared.msg_count,
                    layout.encoding,
                    created_at_ms,
                    byte_offset=layout.body_offset,
                    byte_length=layout.body_length,
                )
            except Exception:
                result = "error"
                raise
            finally:
                if trace_accumulator is not None:
                    trace_accumulator.observe(
                        stage="reserve_offsets",
                        result=result,
                        duration_seconds=time.perf_counter() - started,
                    )
                self._observe_writer_stage(
                    stage="reserve_offsets",
                    result=result,
                    duration_seconds=time.perf_counter() - started,
                )

            started = time.perf_counter()
            result = "success"
            try:
                index_key = self._put_index_entry(
                    prepared.tp,
                    pending.end_offset,
                    pending.to_index_entry(),
                )
            except Exception:
                result = "error"
                raise
            finally:
                if trace_accumulator is not None:
                    trace_accumulator.observe(
                        stage="put_index_entry",
                        result=result,
                        duration_seconds=time.perf_counter() - started,
                    )
                self._observe_writer_stage(
                    stage="put_index_entry",
                    result=result,
                    duration_seconds=time.perf_counter() - started,
                )

            started = time.perf_counter()
            result = "success"
            try:
                self._clear_pending_if_matches(prepared.tp, pending.append_id)
            except Exception:
                result = "error"
                raise
            finally:
                if trace_accumulator is not None:
                    trace_accumulator.observe(
                        stage="clear_pending",
                        result=result,
                        duration_seconds=time.perf_counter() - started,
                    )
                self._observe_writer_stage(
                    stage="clear_pending",
                    result=result,
                    duration_seconds=time.perf_counter() - started,
                )

            if self._metrics is not None:
                self._metrics.observe_offset_range_committed()
            return AppendResult(
                topic=prepared.tp.topic,
                partition=prepared.tp.partition,
                start_offset=pending.start_offset,
                end_offset=pending.end_offset,
                count=pending.msg_count,
                index_key=index_key,
                wal_uri=wal_uri,
            )
        except Exception as exc:
            return exc

    def get_partition_status(self, topic: str, partition: int) -> dict[str, Any]:
        tp = self._tp(topic, partition)
        control, _ = self._get_control(tp)
        cursor = self._get_compaction_cursor(tp)
        return {
            "topic": tp.topic,
            "partition": tp.partition,
            "log_state": control.log_state.value,
            "sequence_counter": control.sequence_counter,
            "pending": None if control.pending is None else control.pending.to_dict(),
            "compaction_cursor": cursor.offset,
        }

    def fence_partition(self, topic: str, partition: int) -> None:
        tp = self._tp(topic, partition)
        while True:
            control, version = self._get_control(tp)
            if control.pending is not None:
                if self._metrics is not None:
                    self._metrics.observe_pending_append_recovery()
                self._materialize_pending(tp, control.pending)
                try:
                    self._clear_pending_if_version(tp, control, version.version_id())
                except oxia.ex.UnexpectedVersionId:
                    continue
                continue
            if control.log_state is LogState.FENCED:
                return
            next_control = ControlRecord(
                log_state=LogState.FENCED,
                sequence_counter=control.sequence_counter,
                pending=None,
            )
            try:
                self._put_control(tp, next_control, version.version_id())
                return
            except oxia.ex.UnexpectedVersionId:
                continue

    def unfence_partition(self, topic: str, partition: int) -> None:
        tp = self._tp(topic, partition)
        while True:
            control, version = self._get_control(tp)
            if control.pending is not None:
                if self._metrics is not None:
                    self._metrics.observe_pending_append_recovery()
                self._materialize_pending(tp, control.pending)
                try:
                    self._clear_pending_if_version(tp, control, version.version_id())
                except oxia.ex.UnexpectedVersionId:
                    continue
                continue
            if control.log_state is LogState.OPEN:
                return
            next_control = ControlRecord(
                log_state=LogState.OPEN,
                sequence_counter=control.sequence_counter,
                pending=None,
            )
            try:
                self._put_control(tp, next_control, version.version_id())
                return
            except oxia.ex.UnexpectedVersionId:
                continue

    def _reserve_offsets(
        self,
        tp: TopicPartition,
        append_id: str,
        data_key: str,
        msg_count: int,
        encoding: str,
        created_at_ms: int,
        *,
        byte_offset: int | None = None,
        byte_length: int | None = None,
    ) -> PendingAppend:
        while True:
            control, version = self._get_control(tp)
            if control.pending is not None:
                if self._metrics is not None:
                    self._metrics.observe_pending_append_recovery()
                self._materialize_pending(tp, control.pending)
                try:
                    self._clear_pending_if_version(tp, control, version.version_id())
                except oxia.ex.UnexpectedVersionId:
                    continue
                continue
            if control.log_state is not LogState.OPEN:
                raise LogPartitionFenced(
                    f"log partition {tp.topic}[{tp.partition}] is fenced"
                )

            start_offset = control.sequence_counter
            end_offset = start_offset + msg_count - 1
            pending = PendingAppend(
                append_id=append_id,
                start_offset=start_offset,
                end_offset=end_offset,
                msg_count=msg_count,
                entry_type=EntryType.WAL,
                data_key=data_key,
                encoding=encoding,
                created_at_ms=created_at_ms,
                byte_offset=byte_offset,
                byte_length=byte_length,
            )
            next_control = ControlRecord(
                log_state=control.log_state,
                sequence_counter=end_offset + 1,
                pending=pending,
            )
            try:
                self._put_control(tp, next_control, version.version_id())
                if self._metrics is not None:
                    self._metrics.observe_offsets_assigned(msg_count)
                return pending
            except oxia.ex.UnexpectedVersionId:
                continue

    def _recover_pending_if_needed(self, tp: TopicPartition) -> None:
        while True:
            control, version = self._get_control(tp)
            if control.pending is None:
                return
            if self._metrics is not None:
                self._metrics.observe_pending_append_recovery()
            self._materialize_pending(tp, control.pending)
            try:
                self._clear_pending_if_version(tp, control, version.version_id())
            except oxia.ex.UnexpectedVersionId:
                continue

    def _materialize_pending(self, tp: TopicPartition, pending: PendingAppend) -> str:
        if self._metrics is not None:
            self._metrics.observe_pending_append_materialization()
        return self._put_index_entry(tp, pending.end_offset, pending.to_index_entry())

    def _clear_pending_if_matches(self, tp: TopicPartition, append_id: str) -> None:
        while True:
            control, version = self._get_control(tp)
            if control.pending is None:
                return
            if control.pending.append_id != append_id:
                return
            try:
                self._clear_pending_if_version(tp, control, version.version_id())
                return
            except oxia.ex.UnexpectedVersionId:
                continue

    def _clear_pending_if_version(
        self,
        tp: TopicPartition,
        control: ControlRecord,
        expected_version_id: int,
    ) -> None:
        next_control = ControlRecord(
            log_state=control.log_state,
            sequence_counter=control.sequence_counter,
            pending=None,
        )
        self._put_control(tp, next_control, expected_version_id)

    def _write_shared_wal_blob(self, blob_id: str, blob: bytes) -> str:
        return self._wal_store.put_bytes(shared_wal_s3_key(self._root_prefix, blob_id), blob)

    def _write_shared_wal_blob_with_trace(
        self,
        blob_id: str,
        blob: bytes,
    ) -> tuple[str, dict[str, Any] | None]:
        wal_store = getattr(self, "_wal_store", None)
        if wal_store is not None:
            key = shared_wal_s3_key(self._root_prefix, blob_id)
            put_with_trace = getattr(wal_store, "put_bytes_with_trace", None)
            if callable(put_with_trace):
                return put_with_trace(key, blob)
        return self._write_shared_wal_blob(blob_id, blob), None

    def _observe_writer_stage(
        self,
        *,
        stage: str,
        result: str,
        duration_seconds: float,
    ) -> None:
        if self._metrics is None:
            return
        self._metrics.observe_writer_stage(
            stage=stage,
            result=result,
            duration_seconds=duration_seconds,
        )

    def _observe_writer_batch_oxia_write(
        self,
        *,
        result: str,
        duration_seconds: float,
    ) -> None:
        if self._metrics is None:
            return
        self._metrics.observe_writer_batch_oxia_write(
            result=result,
            duration_seconds=duration_seconds,
        )

    def _put_index_entry(
        self,
        tp: TopicPartition,
        end_offset: int,
        entry: WalIndexEntry,
    ) -> str:
        index_key = self._paths(tp).index_key(end_offset)
        try:
            self._oxia_put(
                "put",
                index_key,
                self._json_bytes(entry.to_dict()),
                partition_key=self._oxia_partition_key(tp),
                expected_version_id=oxia.EXPECTED_RECORD_DOES_NOT_EXIST,
            )
            if self._metrics is not None:
                self._metrics.observe_index_entry_written()
            return index_key
        except oxia.ex.UnexpectedVersionId:
            _, value, _ = self._oxia_get(
                index_key,
                partition_key=self._oxia_partition_key(tp),
            )
            existing = WalIndexEntry.from_dict(
                self._json_loads(value),
                error_type=InconsistentIndexEntry,
            )
            if existing != entry:
                raise InconsistentIndexEntry(
                    f"inconsistent existing index entry at {index_key}"
                )
            return index_key

    def _get_control(self, tp: TopicPartition) -> tuple[ControlRecord, oxia.Version]:
        paths = self._paths(tp)
        if self._metrics is not None:
            self._metrics.observe_meta_control_read()
        try:
            _, value, version = self._oxia_get(
                paths.control_key,
                partition_key=self._oxia_partition_key(tp),
            )
        except oxia.ex.KeyNotFound as exc:
            raise PartitionNotInitialized(
                f"log partition {tp.topic}[{tp.partition}] is not initialized"
            ) from exc
        return (
            ControlRecord.from_dict(
                self._json_loads(value),
                error_type=InvalidControlRecord,
            ),
            version,
        )

    def _put_control(
        self,
        tp: TopicPartition,
        record: ControlRecord,
        expected_version_id: int,
    ) -> oxia.Version:
        if self._metrics is not None:
            self._metrics.observe_meta_control_cas_attempt()
        try:
            _, version = self._oxia_put(
                "cas",
                self._paths(tp).control_key,
                self._json_bytes(record.to_dict()),
                partition_key=self._oxia_partition_key(tp),
                expected_version_id=expected_version_id,
            )
        except oxia.ex.UnexpectedVersionId:
            if self._metrics is not None:
                self._metrics.observe_meta_control_cas_conflict()
            raise
        if self._metrics is not None:
            self._metrics.observe_meta_control_cas_success()
        return version

    def _get_compaction_cursor(self, tp: TopicPartition) -> CompactionCursorRecord:
        try:
            _, value, _ = self._oxia_get(
                self._paths(tp).compaction_cursor_key,
                partition_key=self._oxia_partition_key(tp),
            )
        except oxia.ex.KeyNotFound as exc:
            raise PartitionNotInitialized(
                f"log partition {tp.topic}[{tp.partition}] is not initialized"
            ) from exc
        return CompactionCursorRecord.from_dict(
            self._json_loads(value),
            error_type=LeaderlessLogWriterError,
        )

    def _create_if_missing(
        self,
        key: str,
        payload: dict[str, Any],
        tp: TopicPartition,
        *,
        secondary_indexes: dict[str, str] | None = None,
    ) -> None:
        try:
            self._oxia_put(
                "put",
                key,
                self._json_bytes(payload),
                partition_key=self._oxia_partition_key(tp),
                expected_version_id=oxia.EXPECTED_RECORD_DOES_NOT_EXIST,
                secondary_indexes=secondary_indexes,
            )
        except oxia.ex.UnexpectedVersionId:
            return

    def _oxia_get(self, key: str, **kwargs: Any) -> Any:
        started = time.perf_counter()
        result = "success"
        try:
            return self._client.get(key, **kwargs)
        except Exception as exc:
            result = self._classify_oxia_result(exc)
            if self._metrics is not None:
                self._metrics.observe_oxia_client_error(type(exc).__name__)
            raise
        finally:
            self._observe_oxia_operation(
                operation="get",
                result=result,
                duration_seconds=time.perf_counter() - started,
            )

    def _oxia_put(self, operation: str, key: str, value: bytes, **kwargs: Any) -> Any:
        started = time.perf_counter()
        result = "success"
        try:
            return self._client.put(key, value, **kwargs)
        except Exception as exc:
            result = self._classify_oxia_result(exc)
            if self._metrics is not None:
                self._metrics.observe_oxia_client_error(type(exc).__name__)
            raise
        finally:
            self._observe_oxia_operation(
                operation=operation,
                result=result,
                duration_seconds=time.perf_counter() - started,
            )

    def _observe_oxia_operation(
        self,
        *,
        operation: str,
        result: str,
        duration_seconds: float,
    ) -> None:
        if self._metrics is None:
            return
        self._metrics.observe_oxia_operation(
            operation=operation,
            result=result,
            duration_seconds=duration_seconds,
        )

    @staticmethod
    def _classify_oxia_result(exc: Exception) -> str:
        if isinstance(exc, oxia.ex.KeyNotFound):
            return "not_found"
        if isinstance(exc, oxia.ex.UnexpectedVersionId):
            return "version_mismatch"
        return "error"

    def _encode_batch_payloads(self, payloads: list[bytes]) -> tuple[bytes, str]:
        return encode_batch_payloads(payloads)

    @staticmethod
    def _normalize_payload(payload: bytes) -> bytes:
        return normalize_payload(payload)

    @staticmethod
    def _json_bytes(payload: Any) -> bytes:
        return json_bytes(payload)

    @staticmethod
    def _json_loads(raw: bytes) -> dict[str, Any]:
        return json_loads(raw)

    @staticmethod
    def _now_ms() -> int:
        return int(time.time() * 1000)

    @staticmethod
    def _optional_env(*names: str) -> str | None:
        for name in names:
            value = os.environ.get(name)
            if value not in (None, ""):
                return value
        return None

    @classmethod
    def _require_env(cls, *names: str) -> str:
        value = cls._optional_env(*names)
        if value is None:
            raise ValueError(f"missing required environment variable: {names[0]}")
        return value

    def _tp(self, topic: str, partition: int) -> TopicPartition:
        if not isinstance(topic, str) or topic == "":
            raise ValueError("topic must be a non-empty string")
        if isinstance(partition, bool) or not isinstance(partition, int) or partition < 0:
            raise ValueError("partition must be a non-negative integer")
        return TopicPartition(topic=topic, partition=partition)

    def _paths(self, tp: TopicPartition) -> TopicPartitionPaths:
        return TopicPartitionPaths.build(self._root_prefix, tp)

    @staticmethod
    def _oxia_partition_key(tp: TopicPartition) -> str:
        return f"{tp.topic}:{tp.partition}"

    def _prepare_shared_groups(
        self,
        groups: list[SharedAppendGroupLike],
    ) -> list[_PreparedSharedAppendGroup]:
        if not groups:
            raise ValueError("groups must not be empty")

        prepared: list[_PreparedSharedAppendGroup] = []
        seen: set[TopicPartition] = set()
        for index, group in enumerate(groups):
            tp = self._tp(group.topic, group.partition)
            if tp in seen:
                raise ValueError(
                    f"duplicate topic-partition in append_shared: {tp.topic}[{tp.partition}]"
                )
            payloads = [self._normalize_payload(payload) for payload in group.payloads]
            if not payloads:
                raise ValueError("group payloads must not be empty")
            seen.add(tp)
            prepared.append(
                _PreparedSharedAppendGroup(
                    input_index=index,
                    tp=tp,
                    payloads=payloads,
                )
            )

        prepared.sort(key=lambda item: (item.tp.topic, item.tp.partition))
        return prepared

    def _encode_shared_blob(
        self,
        groups: list[_PreparedSharedAppendGroup],
        *,
        created_at_ms: int,
    ) -> tuple[bytes, list[_SharedWalBodyLayout]]:
        encoded_groups: list[tuple[_PreparedSharedAppendGroup, bytes, str]] = []
        for group in groups:
            body, encoding = self._encode_batch_payloads(group.payloads)
            encoded_groups.append((group, body, encoding))

        header_entries: list[dict[str, Any]] = [
            {
                "topic": group.tp.topic,
                "partition": group.tp.partition,
                "msg_count": group.msg_count,
                "encoding": encoding,
                "body_offset": 0,
                "body_length": len(body),
            }
            for group, body, encoding in encoded_groups
        ]
        header_bytes = self._json_bytes(
            {
                "version": 1,
                "created_at_ms": created_at_ms,
                "partitions": header_entries,
            }
        )

        for _ in range(8):
            body_offset = 8 + len(header_bytes)
            next_entries: list[dict[str, Any]] = []
            for entry, (_, body, _) in zip(header_entries, encoded_groups):
                next_entry = dict(entry)
                next_entry["body_offset"] = body_offset
                next_entries.append(next_entry)
                body_offset += len(body)

            next_header_bytes = self._json_bytes(
                {
                    "version": 1,
                    "created_at_ms": created_at_ms,
                    "partitions": next_entries,
                }
            )
            header_entries = next_entries
            if len(next_header_bytes) == len(header_bytes):
                header_bytes = next_header_bytes
                break
            header_bytes = next_header_bytes
        else:  # pragma: no cover - fixed-point loop is deterministic
            raise LeaderlessLogWriterError("shared WAL header layout did not converge")

        if len(header_bytes) > 0xFFFFFFFF:
            raise LeaderlessLogWriterError("shared WAL header exceeds uint32 length")

        layouts = [
            _SharedWalBodyLayout(
                input_index=group.input_index,
                tp=group.tp,
                msg_count=group.msg_count,
                encoding=encoding,
                body_offset=int(entry["body_offset"]),
                body_length=int(entry["body_length"]),
            )
            for entry, (group, _, encoding) in zip(header_entries, encoded_groups)
        ]
        blob = (
            struct.pack(">4sI", _BATCH_SHARED_MAGIC, len(header_bytes))
            + header_bytes
            + b"".join(body for _, body, _ in encoded_groups)
        )
        return blob, layouts


@dataclass(frozen=True)
class _BufferedAppendGroup:
    tp: TopicPartition
    payloads: list[bytes]

    @property
    def size_bytes(self) -> int:
        return sum(len(payload) for payload in self.payloads)


@dataclass(frozen=True)
class _Waiter:
    future: Future
    tp: TopicPartition
    msg_count: int
    enqueued_at_monotonic: float


@dataclass
class _PendingBatch:
    buffer: dict[TopicPartition, list[bytes]] = field(default_factory=dict)
    waiters: list[_Waiter] = field(default_factory=list)
    byte_count: int = 0
    first_pending_monotonic: float | None = None
    sealed: bool = False
    sealed_at_monotonic: float | None = None
    trigger: str | None = None


@dataclass
class _FlushJob:
    sequence: int
    groups: list[SharedAppendGroup]
    waiters: list[_Waiter]
    byte_count: int
    payload_bytes: int
    record_count: int
    trigger: str
    started_at_ms: int
    flush_started_monotonic: float
    waiter_queue_waits: list[float]
    uploaded: Any | None = None
    upload_error: Exception | None = None
    upload_completed_monotonic: float | None = None


class _AppendTraceAccumulator:
    def __init__(self) -> None:
        self._stage_duration_seconds: dict[str, float] = {}
        self._stage_counts: dict[str, int] = {}
        self._stage_result_counts: dict[str, dict[str, int]] = {}
        self._lock = threading.Lock()

    def observe(self, *, stage: str, result: str, duration_seconds: float) -> None:
        with self._lock:
            self._stage_duration_seconds[stage] = (
                self._stage_duration_seconds.get(stage, 0.0) + duration_seconds
            )
            self._stage_counts[stage] = self._stage_counts.get(stage, 0) + 1
            stage_results = self._stage_result_counts.setdefault(stage, {})
            stage_results[result] = stage_results.get(result, 0) + 1

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "stage_counts": dict(sorted(self._stage_counts.items())),
                "stage_duration_seconds": dict(sorted(self._stage_duration_seconds.items())),
                "stage_result_counts": {
                    stage: dict(sorted(results.items()))
                    for stage, results in sorted(self._stage_result_counts.items())
                },
            }


def _percentile(values: list[float], quantile: float) -> float | None:
    if not values:
        return None
    if len(values) == 1:
        return values[0]
    ordered = sorted(values)
    index = (len(ordered) - 1) * quantile
    lower = math.floor(index)
    upper = math.ceil(index)
    if lower == upper:
        return ordered[lower]
    fraction = index - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def _summarize_durations(values: list[float]) -> dict[str, float | int | None]:
    if not values:
        return {
            "count": 0,
            "min": None,
            "mean": None,
            "p50": None,
            "p95": None,
            "max": None,
        }
    return {
        "count": len(values),
        "min": min(values),
        "mean": sum(values) / len(values),
        "p50": _percentile(values, 0.50),
        "p95": _percentile(values, 0.95),
        "max": max(values),
    }


class BatchingProducer:
    def __init__(
        self,
        underlying: LeaderlessLogWriter,
        *,
        max_bytes: int = DEFAULT_BATCH_MAX_BYTES,
        max_delay_ms: int = DEFAULT_BATCH_MAX_DELAY_MS,
        max_buffer_bytes: int = DEFAULT_BATCH_MAX_BUFFER_BYTES,
        upload_parallelism: int = DEFAULT_BATCH_UPLOAD_PARALLELISM,
        max_waiters: int | None = None,
        metrics: LeaderlessLogMetrics | None = None,
        flush_trace_path: str | os.PathLike[str] | None = None,
        flush_tracer: FlushTraceWriter | None = None,
        tail_cache: TailCacheWriter | None = None,
    ) -> None:
        self._validate_positive_int(max_bytes, name="max_bytes")
        self._validate_positive_int(max_delay_ms, name="max_delay_ms")
        self._validate_positive_int(max_buffer_bytes, name="max_buffer_bytes")
        self._validate_positive_int(upload_parallelism, name="upload_parallelism")
        if max_buffer_bytes < max_bytes:
            raise ValueError("max_buffer_bytes must be >= max_bytes")
        if max_waiters is not None:
            self._validate_positive_int(max_waiters, name="max_waiters")

        self._underlying = underlying
        self._metrics = metrics
        self._tail_cache = tail_cache
        self._max_bytes = max_bytes
        self._max_delay_ms = max_delay_ms
        self._max_buffer_bytes = max_buffer_bytes
        self._upload_parallelism = upload_parallelism
        self._max_waiters = max_waiters
        self._pending_batches: list[_PendingBatch] = []
        self._queued_batch_bytes = 0
        self._uploading_bytes = 0
        self._uploaded_waiting_commit_bytes = 0
        self._committing_bytes = 0
        self._jobs_by_sequence: dict[int, _FlushJob] = {}
        self._next_job_sequence = 0
        self._next_commit_sequence = 0
        self._cond = threading.Condition()
        self._underlying_lock = threading.Lock()
        self._initialized_partitions_lock = threading.Lock()
        self._initialized_partitions: set[TopicPartition] = set()
        if flush_tracer is not None:
            self._flush_tracer = flush_tracer
        elif flush_trace_path is not None:
            self._flush_tracer = FlushTraceWriter(flush_trace_path)
        else:
            self._flush_tracer = None
        self._flush_id = 0
        self._shutdown = False
        self._closed = False
        self._dispatcher_stopped = False
        self._upload_executor = ThreadPoolExecutor(
            max_workers=self._upload_parallelism,
            thread_name_prefix="llog-batch-upload",
        )
        self._dispatcher_thread = threading.Thread(
            target=self._dispatcher_loop,
            name="leaderless-log-batch-dispatch",
            daemon=True,
        )
        self._commit_thread = threading.Thread(
            target=self._commit_loop,
            name="leaderless-log-batch-commit",
            daemon=True,
        )
        if self._metrics is not None:
            self._metrics.configure_batching(
                max_bytes=max_bytes,
                max_delay_ms=max_delay_ms,
                max_buffer_bytes=max_buffer_bytes,
                upload_parallelism=upload_parallelism,
                max_waiters=max_waiters,
            )
        self._dispatcher_thread.start()
        self._commit_thread.start()

    @classmethod
    def from_env(
        cls,
        underlying: LeaderlessLogWriter | None = None,
        *,
        max_bytes: int | None = None,
        max_delay_ms: int | None = None,
        max_buffer_bytes: int | None = None,
        upload_parallelism: int | None = None,
        max_waiters: int | None = None,
        metrics: LeaderlessLogMetrics | None = None,
        tail_cache: TailCacheWriter | None = None,
    ) -> "BatchingProducer":
        resolved_max_bytes = (
            max_bytes
            if max_bytes is not None
            else int(os.environ.get("LLOG_BATCH_MAX_BYTES", str(DEFAULT_BATCH_MAX_BYTES)))
        )
        resolved_max_delay_ms = (
            max_delay_ms
            if max_delay_ms is not None
            else int(
                os.environ.get(
                    "LLOG_BATCH_MAX_DELAY_MS",
                    str(DEFAULT_BATCH_MAX_DELAY_MS),
                )
            )
        )
        resolved_max_buffer_bytes = (
            max_buffer_bytes
            if max_buffer_bytes is not None
            else int(
                os.environ.get(
                    "LLOG_BATCH_MAX_BUFFER_BYTES",
                    str(DEFAULT_BATCH_MAX_BUFFER_BYTES),
                )
            )
        )
        resolved_upload_parallelism = (
            upload_parallelism
            if upload_parallelism is not None
            else int(
                os.environ.get(
                    "LLOG_BATCH_UPLOAD_PARALLELISM",
                    str(DEFAULT_BATCH_UPLOAD_PARALLELISM),
                )
            )
        )
        resolved_max_waiters = max_waiters
        if resolved_max_waiters is None:
            raw_max_waiters = os.environ.get("LLOG_BATCH_MAX_WAITERS")
            if raw_max_waiters not in (None, ""):
                resolved_max_waiters = int(raw_max_waiters)
        resolved_flush_trace_path = os.environ.get("LLOG_BATCH_FLUSH_TRACE_PATH")
        return cls(
            underlying or LeaderlessLogWriter.from_env(metrics=metrics),
            max_bytes=resolved_max_bytes,
            max_delay_ms=resolved_max_delay_ms,
            max_buffer_bytes=resolved_max_buffer_bytes,
            upload_parallelism=resolved_upload_parallelism,
            max_waiters=resolved_max_waiters,
            metrics=metrics,
            flush_trace_path=resolved_flush_trace_path,
            tail_cache=tail_cache,
        )

    def initialize_partition(self, topic: str, partition: int) -> None:
        tp = TopicPartition(topic=topic, partition=partition)
        started = time.perf_counter()
        lock_wait_seconds = 0.0
        result = "error"
        with self._cond:
            if self._shutdown:
                raise RuntimeError("batching producer is closed")
        with self._initialized_partitions_lock:
            if tp in self._initialized_partitions:
                result = "cached"
                if self._metrics is not None:
                    self._metrics.observe_partition_initialization(
                        result=result,
                        duration_seconds=time.perf_counter() - started,
                        lock_wait_seconds=lock_wait_seconds,
                    )
                return
        lock_wait_started = time.perf_counter()
        with self._underlying_lock:
            lock_wait_seconds = time.perf_counter() - lock_wait_started
            with self._initialized_partitions_lock:
                if tp in self._initialized_partitions:
                    result = "cached"
                    if self._metrics is not None:
                        self._metrics.observe_partition_initialization(
                            result=result,
                            duration_seconds=time.perf_counter() - started,
                            lock_wait_seconds=lock_wait_seconds,
                        )
                    return
            try:
                self._underlying.initialize_partition(topic, partition)
            except Exception:
                if self._metrics is not None:
                    self._metrics.observe_partition_initialization(
                        result=result,
                        duration_seconds=time.perf_counter() - started,
                        lock_wait_seconds=lock_wait_seconds,
                    )
                raise
            with self._initialized_partitions_lock:
                self._initialized_partitions.add(tp)
            result = "success"
            if self._metrics is not None:
                self._metrics.observe_partition_initialization(
                    result=result,
                    duration_seconds=time.perf_counter() - started,
                    lock_wait_seconds=lock_wait_seconds,
                )

    def append_shared(
        self,
        groups: list[SharedAppendGroupLike],
    ) -> list[AppendResult | Exception]:
        buffered_groups = self._prepare_buffered_groups(groups)
        enqueue_size = sum(group.size_bytes for group in buffered_groups)
        waiter_count = len(buffered_groups)
        futures: list[Future] = []

        enqueue_lock_wait_started = time.perf_counter()
        with self._cond:
            enqueue_lock_wait_seconds = time.perf_counter() - enqueue_lock_wait_started
            enqueue_lock_hold_started = time.perf_counter()
            if self._shutdown:
                raise RuntimeError("batching producer is closed")
            if (
                self._queued_batch_bytes
                + self._nonqueued_batch_bytes_locked()
                + enqueue_size
                > self._max_buffer_bytes
            ):
                if self._metrics is not None:
                    self._metrics.observe_batch_backpressure_rejection()
                    self._metrics.observe_batch_append_stage(
                        stage="enqueue_lock_wait",
                        duration_seconds=enqueue_lock_wait_seconds,
                    )
                    self._metrics.observe_batch_append_stage(
                        stage="enqueue_lock_hold",
                        duration_seconds=time.perf_counter() - enqueue_lock_hold_started,
                    )
                raise BackPressureRejected(
                    "uncommitted payload bytes would exceed limit "
                    f"{self._max_buffer_bytes}"
                )
            if (
                self._max_waiters is not None
                and self._waiters_current_locked() + waiter_count > self._max_waiters
            ):
                if self._metrics is not None:
                    self._metrics.observe_batch_backpressure_rejection()
                    self._metrics.observe_batch_append_stage(
                        stage="enqueue_lock_wait",
                        duration_seconds=enqueue_lock_wait_seconds,
                    )
                    self._metrics.observe_batch_append_stage(
                        stage="enqueue_lock_hold",
                        duration_seconds=time.perf_counter() - enqueue_lock_hold_started,
                    )
                raise BackPressureRejected(
                    "unresolved append waiters would exceed limit "
                    f"{self._max_waiters}"
                )

            enqueued_at = time.monotonic()
            batch = self._append_target_batch_locked(enqueue_size)
            if batch.first_pending_monotonic is None:
                batch.first_pending_monotonic = enqueued_at
            for group in buffered_groups:
                batch.buffer.setdefault(group.tp, []).extend(group.payloads)
                batch.byte_count += group.size_bytes
                self._queued_batch_bytes += group.size_bytes
                future: Future = Future()
                futures.append(future)
                batch.waiters.append(
                    _Waiter(
                        future=future,
                        tp=group.tp,
                        msg_count=len(group.payloads),
                        enqueued_at_monotonic=enqueued_at,
                    )
                )
            if batch.byte_count >= self._max_bytes:
                self._seal_batch_locked(batch, trigger="size")
            if self._metrics is not None:
                self._metrics.observe_batch_enqueue(
                    group_count=len(buffered_groups),
                    payload_bytes=enqueue_size,
                )
                self._set_batch_depth_metrics_locked()

            self._cond.notify_all()
            if self._metrics is not None:
                self._metrics.observe_batch_append_stage(
                    stage="enqueue_lock_wait",
                    duration_seconds=enqueue_lock_wait_seconds,
                )
                self._metrics.observe_batch_append_stage(
                    stage="enqueue_lock_hold",
                    duration_seconds=time.perf_counter() - enqueue_lock_hold_started,
                )

        outcomes: list[AppendResult | Exception] = []
        future_wait_started = time.perf_counter()
        for future in futures:
            try:
                outcomes.append(future.result())
            except Exception as exc:
                outcomes.append(exc)
        if self._metrics is not None:
            self._metrics.observe_batch_append_stage(
                stage="future_wait",
                duration_seconds=time.perf_counter() - future_wait_started,
            )
        return outcomes

    def close(self) -> None:
        with self._cond:
            if self._closed:
                return
            self._shutdown = True
            self._cond.notify_all()

        self._dispatcher_thread.join()
        self._upload_executor.shutdown(wait=True)
        with self._cond:
            self._cond.notify_all()
        self._commit_thread.join()
        if self._flush_tracer is not None:
            self._flush_tracer.close()
        with self._underlying_lock:
            self._underlying.close()
        self._closed = True

    def _prepare_buffered_groups(
        self,
        groups: list[SharedAppendGroupLike],
    ) -> list[_BufferedAppendGroup]:
        if not groups:
            raise ValueError("groups must not be empty")
        prepared: list[_BufferedAppendGroup] = []
        for group in groups:
            tp = self._tp(group.topic, group.partition)
            payloads = [LeaderlessLogWriter._normalize_payload(payload) for payload in group.payloads]
            if not payloads:
                raise ValueError("group payloads must not be empty")
            prepared.append(_BufferedAppendGroup(tp=tp, payloads=payloads))
        return prepared

    def _dispatcher_loop(self) -> None:
        while True:
            with self._cond:
                while not self._pending_batches and not self._shutdown:
                    self._cond.wait()
                if self._shutdown and not self._pending_batches:
                    self._dispatcher_stopped = True
                    self._cond.notify_all()
                    return

                batch, trigger = self._take_next_dispatch_batch_locked()
                if batch is None:
                    continue
                groups = [
                    SharedAppendGroup(topic=tp.topic, partition=tp.partition, payloads=payloads)
                    for tp, payloads in sorted(
                        batch.buffer.items(),
                        key=lambda item: (item[0].topic, item[0].partition),
                    )
                ]
                payload_bytes = sum(
                    sum(len(payload) for payload in group.payloads) for group in groups
                )
                record_count = sum(len(group.payloads) for group in groups)
                flush_started = time.monotonic()
                flush_started_ms = int(time.time() * 1000)
                waiter_queue_waits = [
                    flush_started - waiter.enqueued_at_monotonic for waiter in batch.waiters
                ]
                sequence = self._next_job_sequence
                self._next_job_sequence += 1
                job = _FlushJob(
                    sequence=sequence,
                    groups=groups,
                    waiters=list(batch.waiters),
                    byte_count=batch.byte_count,
                    payload_bytes=payload_bytes,
                    record_count=record_count,
                    trigger=trigger,
                    started_at_ms=flush_started_ms,
                    flush_started_monotonic=flush_started,
                    waiter_queue_waits=waiter_queue_waits,
                )
                self._jobs_by_sequence[sequence] = job
                self._queued_batch_bytes -= batch.byte_count
                self._uploading_bytes += batch.byte_count
                if self._metrics is not None:
                    if batch.sealed_at_monotonic is not None:
                        self._metrics.observe_batch_seal_to_flush_start(
                            flush_started - batch.sealed_at_monotonic
                        )
                    for queue_wait_seconds in waiter_queue_waits:
                        self._metrics.observe_batch_queue_wait(queue_wait_seconds)
                    self._set_batch_depth_metrics_locked()
                self._upload_executor.submit(self._upload_job, job)

    def _upload_job(self, job: _FlushJob) -> None:
        uploaded: Any | None = None
        error: Exception | None = None
        try:
            prepare_upload = getattr(self._underlying, "prepare_shared_upload", None)
            upload_prepared = getattr(self._underlying, "upload_prepared_shared", None)
            if callable(prepare_upload) and callable(upload_prepared):
                prepared = prepare_upload(job.groups)
                uploaded = upload_prepared(prepared)
            else:
                uploaded = job.groups
        except Exception as exc:
            error = exc
        completed_monotonic = time.monotonic()
        with self._cond:
            self._uploading_bytes -= job.byte_count
            if error is None:
                self._uploaded_waiting_commit_bytes += job.byte_count
                job.uploaded = uploaded
            else:
                job.upload_error = error
            job.upload_completed_monotonic = completed_monotonic
            if self._metrics is not None:
                self._set_batch_depth_metrics_locked()
            self._cond.notify_all()

    def _commit_loop(self) -> None:
        while True:
            with self._cond:
                while True:
                    job = self._jobs_by_sequence.get(self._next_commit_sequence)
                    if (
                        job is None
                        and self._shutdown
                        and self._dispatcher_stopped
                        and not self._jobs_by_sequence
                    ):
                        return
                    if job is not None and job.upload_completed_monotonic is not None:
                        break
                    self._cond.wait()

                commit_queue_wait_seconds = max(
                    time.monotonic() - job.upload_completed_monotonic,
                    0.0,
                )
                if self._metrics is not None:
                    self._metrics.observe_batch_commit_queue_wait(
                        commit_queue_wait_seconds
                    )
                if job.upload_error is None:
                    self._uploaded_waiting_commit_bytes -= job.byte_count
                    self._committing_bytes += job.byte_count
                    if self._metrics is not None:
                        self._set_batch_depth_metrics_locked()

            self._commit_job(job)

            with self._cond:
                if job.upload_error is None:
                    self._committing_bytes -= job.byte_count
                self._jobs_by_sequence.pop(job.sequence, None)
                self._next_commit_sequence += 1
                if self._metrics is not None:
                    self._set_batch_depth_metrics_locked()
                self._cond.notify_all()

    def _commit_job(self, job: _FlushJob) -> None:
        result = "error"
        outcomes: list[AppendResult | Exception] | None = None
        tail_cache_publish_seconds = 0.0
        started = job.flush_started_monotonic

        if job.upload_error is None:
            uploaded = job.uploaded
            try:
                commit_uploaded = getattr(self._underlying, "commit_uploaded_shared", None)
                if callable(commit_uploaded):
                    outcomes = commit_uploaded(uploaded)
                else:
                    outcomes = self._underlying.append_shared(uploaded)
                success_count = sum(
                    1 for outcome in outcomes if not isinstance(outcome, Exception)
                )
                if success_count == len(outcomes):
                    result = "success"
                elif success_count == 0:
                    result = "error"
                else:
                    result = "partial_error"
                tail_cache_publish_started = time.perf_counter()
                self._publish_tail_cache(job.groups, outcomes)
                tail_cache_publish_seconds = time.perf_counter() - tail_cache_publish_started
                self._fan_out_results(job.groups, outcomes, job.waiters)
            except Exception as exc:
                result = "error"
                self._fail_all(job.waiters, exc)
        else:
            self._fail_all(job.waiters, job.upload_error)

        flush_duration_seconds = time.monotonic() - started
        if self._metrics is not None:
            self._metrics.observe_batch_flush(
                trigger=job.trigger,
                result=result,
                duration_seconds=flush_duration_seconds,
                waiter_count=len(job.waiters),
                group_count=len(job.groups),
                record_count=job.record_count,
                payload_bytes=job.payload_bytes,
            )
        self._write_flush_trace(
            started_at_ms=job.started_at_ms,
            trigger=job.trigger,
            result=result,
            duration_seconds=flush_duration_seconds,
            groups=job.groups,
            outcomes=outcomes,
            waiter_count=len(job.waiters),
            waiter_queue_waits=job.waiter_queue_waits,
            record_count=job.record_count,
            payload_bytes=job.payload_bytes,
            tail_cache_publish_seconds=tail_cache_publish_seconds,
        )

    def _take_next_dispatch_batch_locked(self) -> tuple[_PendingBatch | None, str]:
        while self._pending_batches:
            batch = self._pending_batches[0]
            if self._shutdown:
                trigger = batch.trigger or "close"
                self._pending_batches.pop(0)
                return batch, trigger
            if batch.sealed:
                self._pending_batches.pop(0)
                return batch, batch.trigger or "size"
            if batch.first_pending_monotonic is None:
                self._pending_batches.pop(0)
                continue
            deadline = batch.first_pending_monotonic + (self._max_delay_ms / 1000)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self._seal_batch_locked(batch, trigger="time")
                self._pending_batches.pop(0)
                return batch, "time"
            self._cond.wait(timeout=remaining)
        return None, "none"

    def _append_target_batch_locked(self, enqueue_size: int) -> _PendingBatch:
        batch = self._pending_batches[-1] if self._pending_batches else None
        if batch is not None and batch.sealed:
            batch = None
        if (
            batch is not None
            and batch.byte_count > 0
            and batch.byte_count + enqueue_size > self._max_bytes
        ):
            self._seal_batch_locked(batch, trigger="size")
            batch = None
        if batch is None:
            batch = _PendingBatch()
            self._pending_batches.append(batch)
        return batch

    def _seal_batch_locked(self, batch: _PendingBatch, *, trigger: str) -> None:
        batch.sealed = True
        if batch.sealed_at_monotonic is None:
            batch.sealed_at_monotonic = time.monotonic()
        if batch.trigger is None:
            batch.trigger = trigger

    def _set_batch_depth_metrics_locked(self) -> None:
        if self._metrics is None:
            return
        oldest_pending_started = min(
            (
                batch.first_pending_monotonic
                for batch in self._pending_batches
                if batch.first_pending_monotonic is not None
            ),
            default=None,
        )
        self._metrics.set_batch_depth_snapshot(
            queued_payload_bytes_current=self._queued_batch_bytes,
            inflight_flush_bytes_current=self._nonqueued_batch_bytes_locked(),
            waiters_current=self._waiters_current_locked(),
            pending_batches_current=len(self._pending_batches),
            sealed_batches_current=sum(1 for batch in self._pending_batches if batch.sealed),
            oldest_pending_started_monotonic=oldest_pending_started,
            uploading_bytes_current=self._uploading_bytes,
            uploaded_commit_queue_bytes_current=self._uploaded_waiting_commit_bytes,
            committing_bytes_current=self._committing_bytes,
        )

    def _nonqueued_batch_bytes_locked(self) -> int:
        return (
            self._uploading_bytes
            + self._uploaded_waiting_commit_bytes
            + self._committing_bytes
        )

    def _waiters_current_locked(self) -> int:
        return sum(len(batch.waiters) for batch in self._pending_batches) + sum(
            len(job.waiters) for job in self._jobs_by_sequence.values()
        )

    def _write_flush_trace(
        self,
        *,
        started_at_ms: int,
        trigger: str,
        result: str,
        duration_seconds: float,
        groups: list[SharedAppendGroup],
        outcomes: list[AppendResult | Exception] | None,
        waiter_count: int,
        waiter_queue_waits: list[float],
        record_count: int,
        payload_bytes: int,
        tail_cache_publish_seconds: float,
    ) -> None:
        tracer = self._flush_tracer
        if tracer is None:
            return
        self._flush_id += 1
        writer_trace: dict[str, Any] | None = None
        consume_trace = getattr(self._underlying, "consume_last_append_trace", None)
        if callable(consume_trace):
            try:
                writer_trace = consume_trace()
            except Exception:
                writer_trace = None
        payload: dict[str, Any] = {
            "duration_seconds": duration_seconds,
            "flush_id": self._flush_id,
            "group_count": len(groups),
            "groups": [
                {
                    "partition": group.partition,
                    "payload_bytes": sum(len(payload) for payload in group.payloads),
                    "record_count": len(group.payloads),
                    "topic": group.topic,
                }
                for group in groups
            ],
            "outcomes": {
                "error_count": 0
                if outcomes is None
                else sum(1 for outcome in outcomes if isinstance(outcome, Exception)),
                "success_count": 0
                if outcomes is None
                else sum(1 for outcome in outcomes if not isinstance(outcome, Exception)),
            },
            "payload_bytes": payload_bytes,
            "queue_wait_seconds": _summarize_durations(waiter_queue_waits),
            "record_count": record_count,
            "result": result,
            "started_at_ms": started_at_ms,
            "tail_cache_publish_seconds": tail_cache_publish_seconds,
            "trigger": trigger,
            "waiter_count": waiter_count,
        }
        if writer_trace is not None:
            payload["writer"] = writer_trace
        try:
            tracer.write(payload)
        except Exception:  # pragma: no cover - tracing must not affect flushes
            pass

    def _publish_tail_cache(
        self,
        groups: list[SharedAppendGroup],
        outcomes: list[AppendResult | Exception],
    ) -> None:
        if self._tail_cache is None:
            return
        segments: list[tuple[str, int, int, list[bytes]]] = []
        for group, outcome in zip(groups, outcomes):
            if isinstance(outcome, Exception):
                continue
            segments.append((
                outcome.topic,
                outcome.partition,
                outcome.start_offset,
                group.payloads,
            ))
        if not segments:
            return

        append_record_segments = getattr(self._tail_cache, "append_record_segments", None)
        if callable(append_record_segments):
            try:
                append_record_segments(segments)
                return
            except Exception:
                return

        for topic, partition, start_offset, payloads in segments:
            try:
                self._tail_cache.append_records(topic, partition, start_offset, payloads)
            except Exception:
                pass

    def _fan_out_results(
        self,
        groups: list[SharedAppendGroup],
        outcomes: list[AppendResult | Exception],
        waiters: list[_Waiter],
    ) -> None:
        if len(outcomes) != len(groups):
            self._fail_all(waiters, RuntimeError("flush result count did not match buffered groups"))
            return

        waiters_by_tp: dict[TopicPartition, list[_Waiter]] = {}
        for waiter in waiters:
            waiters_by_tp.setdefault(waiter.tp, []).append(waiter)

        for group, outcome in zip(groups, outcomes):
            tp = TopicPartition(group.topic, group.partition)
            partition_waiters = waiters_by_tp.get(tp, [])
            if isinstance(outcome, Exception):
                self._fail_all(partition_waiters, outcome)
                continue

            expected_count = sum(waiter.msg_count for waiter in partition_waiters)
            if expected_count != outcome.count:
                self._fail_all(
                    partition_waiters,
                    RuntimeError(
                        f"flush count mismatch for {tp.topic}[{tp.partition}]: "
                        f"expected {expected_count}, got {outcome.count}"
                    ),
                )
                continue
            if outcome.end_offset - outcome.start_offset + 1 != outcome.count:
                self._fail_all(
                    partition_waiters,
                    RuntimeError(
                        f"flush offsets do not match count for {tp.topic}[{tp.partition}]"
                    ),
                )
                continue

            cursor = outcome.start_offset
            for waiter in partition_waiters:
                end_offset = cursor + waiter.msg_count - 1
                waiter.future.set_result(
                    AppendResult(
                        topic=tp.topic,
                        partition=tp.partition,
                        start_offset=cursor,
                        end_offset=end_offset,
                        count=waiter.msg_count,
                        index_key=outcome.index_key,
                        wal_uri=outcome.wal_uri,
                    )
                )
                cursor = end_offset + 1

            if cursor != outcome.end_offset + 1:
                raise RuntimeError(f"offset fanout mismatch for {tp.topic}[{tp.partition}]")

    @staticmethod
    def _fail_all(waiters: list[_Waiter], exc: Exception) -> None:
        for waiter in waiters:
            if not waiter.future.done():
                waiter.future.set_exception(exc)

    @staticmethod
    def _validate_positive_int(value: int, *, name: str) -> None:
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ValueError(f"{name} must be a positive integer")

    @staticmethod
    def _tp(topic: str, partition: int) -> TopicPartition:
        if not isinstance(topic, str) or topic == "":
            raise ValueError("topic must be a non-empty string")
        if isinstance(partition, bool) or not isinstance(partition, int) or partition < 0:
            raise ValueError("partition must be a non-negative integer")
        return TopicPartition(topic=topic, partition=partition)


__all__ = [
    "AppendResult",
    "BackPressureRejected",
    "BatchingProducer",
    "CompactionCursorRecord",
    "ControlRecord",
    "DEFAULT_BATCH_MAX_BUFFER_BYTES",
    "DEFAULT_BATCH_MAX_BYTES",
    "DEFAULT_BATCH_MAX_DELAY_MS",
    "DEFAULT_WRITER_METADATA_PARALLELISM",
    "EntryType",
    "InconsistentIndexEntry",
    "InvalidControlRecord",
    "LeaderlessLogWriter",
    "LeaderlessLogWriterError",
    "LogPartitionFenced",
    "LogState",
    "MAX_WRITER_METADATA_PARALLELISM",
    "PartitionNotInitialized",
    "PendingAppend",
    "S3ClientConfig",
    "S3ObjectStoreConfig",
    "S3WalBlobStore",
    "SharedAppendGroup",
    "SharedAppendGroupLike",
    "TopicPartition",
    "TopicPartitionPaths",
    "WalBlobStore",
    "WalIndexEntry",
    "shared_wal_s3_key",
]
