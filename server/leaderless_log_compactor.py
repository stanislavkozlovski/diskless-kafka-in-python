from __future__ import annotations

import os
import time
import uuid
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Protocol, TypeVar

import oxia
import oxia.ex

from .leaderless_log_common import (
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
    PARTITION_DISCOVERY_INDEX,
    decode_batch_payloads,
    encode_batch_payloads,
    json_bytes,
    json_loads,
    normalize_payload,
    partition_discovery_scan_range,
    parse_s3_uri,
    resolve_s3_object_store_config,
)
from .leaderless_log_metrics import LeaderlessLogMetrics

_T = TypeVar("_T")


class LeaderlessLogCompactorError(Exception):
    pass


class PartitionNotInitialized(LeaderlessLogCompactorError):
    pass


class InconsistentIndexEntry(LeaderlessLogCompactorError):
    pass


class InvalidControlRecord(LeaderlessLogCompactorError):
    pass


class InvalidCompactionRecord(LeaderlessLogCompactorError):
    pass


class InvalidCompactorClaimRecord(LeaderlessLogCompactorError):
    pass


class CompactionConflict(LeaderlessLogCompactorError):
    pass


class BlobStore(Protocol):
    def put_bytes(self, key: str, data: bytes) -> str: ...

    def get_bytes(self, uri: str) -> bytes: ...

    def get_range(self, uri: str, byte_offset: int, byte_length: int) -> bytes: ...


class S3BlobStore:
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

    @staticmethod
    def _build_client(config: S3ClientConfig) -> Any:
        try:
            import boto3
            from botocore.config import Config
        except ImportError as exc:  # pragma: no cover - depends on runtime env
            raise LeaderlessLogCompactorError(
                "boto3 is required for the default S3 blob store"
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
        started = time.perf_counter()
        result = "success"
        try:
            self._client.put_object(Bucket=self._bucket, Key=key, Body=data)
            return self.object_uri(key)
        except Exception:
            result = "error"
            raise
        finally:
            if self._metrics is not None:
                self._metrics.observe_s3_operation(
                    operation="put",
                    result=result,
                    duration_seconds=time.perf_counter() - started,
                )

    def get_bytes(self, uri: str) -> bytes:
        bucket, key = self._parse_uri(uri)
        started = time.perf_counter()
        result = "success"
        try:
            response = self._client.get_object(Bucket=bucket, Key=key)
            return self._read_body(response)
        except Exception as exc:
            result = self._classify_s3_result(exc)
            raise
        finally:
            if self._metrics is not None:
                self._metrics.observe_s3_operation(
                    operation="get",
                    result=result,
                    duration_seconds=time.perf_counter() - started,
                )

    def get_range(self, uri: str, byte_offset: int, byte_length: int) -> bytes:
        bucket, key = self._parse_uri(uri)
        started = time.perf_counter()
        result = "success"
        try:
            response = self._client.get_object(
                Bucket=bucket,
                Key=key,
                Range=f"bytes={byte_offset}-{byte_offset + byte_length - 1}",
            )
            return self._read_body(response)
        except Exception as exc:
            result = self._classify_s3_result(exc)
            raise
        finally:
            if self._metrics is not None:
                self._metrics.observe_s3_operation(
                    operation="range_get",
                    result=result,
                    duration_seconds=time.perf_counter() - started,
                )

    @staticmethod
    def _read_body(response: dict[str, Any]) -> bytes:
        body = response["Body"]
        try:
            return body.read()
        finally:
            close = getattr(body, "close", None)
            if callable(close):
                close()

    @staticmethod
    def _parse_uri(uri: str) -> tuple[str, str]:
        return parse_s3_uri(uri)

    @staticmethod
    def _classify_s3_result(exc: Exception) -> str:
        response = getattr(exc, "response", None)
        if isinstance(response, dict):
            code = response.get("Error", {}).get("Code")
            if code in {"404", "NoSuchBucket", "NoSuchKey"}:
                return "not_found"
        return "error"


class CompactionState(str, Enum):
    WRITING_COMPACTED_INDEX = "WRITING_COMPACTED_INDEX"
    DELETING_OLD = "DELETING_OLD"
    UPDATING_CURSOR = "UPDATING_CURSOR"


@dataclass(frozen=True)
class PendingCompaction:
    compaction_id: str
    state: CompactionState
    start_offset: int
    end_offset: int
    msg_count: int
    data_key: str
    encoding: str
    created_at_ms: int
    tail_start_offset: int | None = None
    input_entry_count: int | None = None

    def to_dict(self) -> dict[str, Any]:
        data = {
            "compaction_id": self.compaction_id,
            "state": self.state.value,
            "start_offset": self.start_offset,
            "end_offset": self.end_offset,
            "msg_count": self.msg_count,
            "data_key": self.data_key,
            "encoding": self.encoding,
            "created_at_ms": self.created_at_ms,
        }
        if self.tail_start_offset is not None:
            data["tail_start_offset"] = self.tail_start_offset
        if self.input_entry_count is not None:
            data["input_entry_count"] = self.input_entry_count
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "PendingCompaction":
        start_offset = int(data["start_offset"])
        end_offset = int(data["end_offset"])
        msg_count = int(data["msg_count"])
        tail_start_offset_raw = data.get("tail_start_offset")
        tail_start_offset = (
            None if tail_start_offset_raw is None else int(tail_start_offset_raw)
        )
        input_entry_count_raw = data.get("input_entry_count")
        input_entry_count = (
            None if input_entry_count_raw is None else int(input_entry_count_raw)
        )
        if start_offset <= 0 or end_offset < start_offset:
            raise InvalidCompactionRecord("invalid compaction offset range")
        if msg_count <= 0 or end_offset - start_offset + 1 != msg_count:
            raise InvalidCompactionRecord("compaction msg_count does not match offsets")
        if tail_start_offset is not None and not (
            start_offset <= tail_start_offset <= end_offset
        ):
            raise InvalidCompactionRecord(
                "tail_start_offset must fall within the compaction range"
            )
        if input_entry_count is not None and input_entry_count <= 0:
            raise InvalidCompactionRecord("input_entry_count must be positive")
        return cls(
            compaction_id=str(data["compaction_id"]),
            state=CompactionState(data["state"]),
            start_offset=start_offset,
            end_offset=end_offset,
            msg_count=msg_count,
            data_key=str(data["data_key"]),
            encoding=str(data["encoding"]),
            created_at_ms=int(data["created_at_ms"]),
            tail_start_offset=tail_start_offset,
            input_entry_count=input_entry_count,
        )

    def to_index_entry(self) -> WalIndexEntry:
        return WalIndexEntry(
            entry_type=EntryType.COMPACTED,
            msg_count=self.msg_count,
            data_key=self.data_key,
            encoding=self.encoding,
            created_at_ms=self.created_at_ms,
        )


@dataclass(frozen=True)
class IndexedEntry:
    index_key: str
    start_offset: int
    end_offset: int
    entry: WalIndexEntry


@dataclass(frozen=True)
class CompactionCandidate:
    start_offset: int
    end_offset: int
    msg_count: int
    entries: tuple[IndexedEntry, ...]


@dataclass(frozen=True)
class CompactionResult:
    topic: str
    partition: int
    start_offset: int
    end_offset: int
    count: int
    index_key: str
    compacted_uri: str


@dataclass(frozen=True)
class CompactorClaimRecord:
    compactor_id: str
    claimed_at_ms: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "compactor_id": self.compactor_id,
            "claimed_at_ms": self.claimed_at_ms,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CompactorClaimRecord":
        compactor_id = str(data["compactor_id"])
        if compactor_id == "":
            raise InvalidCompactorClaimRecord("compactor_id must be non-empty")
        claimed_at_ms = int(data["claimed_at_ms"])
        if claimed_at_ms < 0:
            raise InvalidCompactorClaimRecord("claimed_at_ms must be >= 0")
        return cls(
            compactor_id=compactor_id,
            claimed_at_ms=claimed_at_ms,
        )


@dataclass(frozen=True)
class CompactorClaim:
    topic: str
    partition: int
    compactor_id: str
    claimed_at_ms: int
    version_id: int


class LeaderlessLogCompactor:
    """Compactor for the leaderless log.

    Crash-recovery protocol (compaction state machine):
        Compaction progress is tracked via a PendingCompaction record in Oxia
        that moves through three states:
          1. WRITING_COMPACTED_INDEX — overwrite the tail index entry to point
             at the new compacted blob.
          2. DELETING_OLD — delete the old (now-merged) index entries.
          3. UPDATING_CURSOR — advance the compaction cursor past the
             compacted range and delete the PendingCompaction record.
        If the compactor crashes at any point, the next run (or another
        compactor) reads the PendingCompaction record and resumes from the
        current state. Each state transition is a CAS on the compaction key,
        so exactly-once progress is guaranteed.
    """

    def __init__(
        self,
        service_address: str,
        namespace: str = "default",
        root_prefix: str = "llog",
        session_timeout_ms: int = 30_000,
        client_identifier: str | None = None,
        blob_store: BlobStore | None = None,
        s3_config: S3ObjectStoreConfig | None = None,
        s3_bucket: str | None = None,
        s3_endpoint_url: str | None = None,
        s3_region_name: str | None = None,
        s3_access_key_id: str | None = None,
        s3_secret_access_key: str | None = None,
        s3_session_token: str | None = None,
        metrics: LeaderlessLogMetrics | None = None,
    ) -> None:
        self._client = oxia.Client(
            service_address,
            namespace=namespace,
            session_timeout_ms=session_timeout_ms,
            client_identifier=client_identifier,
        )
        self._root_prefix = root_prefix.rstrip("/")
        self._metrics = metrics
        if blob_store is not None:
            self._blob_store = blob_store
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
                kwargs: dict[str, Any] = {
                    "config": s3_config,
                    "endpoint_url": s3_endpoint_url,
                    "region_name": s3_region_name,
                    "access_key_id": s3_access_key_id,
                    "secret_access_key": s3_secret_access_key,
                    "session_token": s3_session_token,
                }
                if metrics is not None:
                    kwargs["metrics"] = metrics
                self._blob_store = S3BlobStore(s3_bucket, **kwargs)
            else:
                kwargs = {"config": s3_config}
                if metrics is not None:
                    kwargs["metrics"] = metrics
                self._blob_store = S3BlobStore(**kwargs)
        elif s3_bucket is not None:
            kwargs = {
                "endpoint_url": s3_endpoint_url,
                "region_name": s3_region_name,
                "access_key_id": s3_access_key_id,
                "secret_access_key": s3_secret_access_key,
                "session_token": s3_session_token,
            }
            if metrics is not None:
                kwargs["metrics"] = metrics
            self._blob_store = S3BlobStore(s3_bucket, **kwargs)
        else:
            raise ValueError("either blob_store or s3_bucket must be provided")

    @classmethod
    def from_env(
        cls,
        *,
        service_address: str | None = None,
        namespace: str | None = None,
        root_prefix: str | None = None,
        session_timeout_ms: int | None = None,
        client_identifier: str | None = None,
        blob_store: BlobStore | None = None,
        metrics: LeaderlessLogMetrics | None = None,
    ) -> "LeaderlessLogCompactor":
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

        if blob_store is not None:
            return cls(
                resolved_service_address,
                namespace=resolved_namespace,
                root_prefix=resolved_root_prefix,
                session_timeout_ms=resolved_session_timeout_ms,
                client_identifier=resolved_client_identifier,
                blob_store=blob_store,
                metrics=metrics,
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
        )

    def __enter__(self) -> "LeaderlessLogCompactor":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def compact_once(
        self,
        topic: str,
        partition: int,
        *,
        max_offsets: int | None = None,
    ) -> CompactionResult | None:
        # Compaction path:
        #   1. Recover any in-flight writer append (pending in control record)
        #   2. Recover any in-flight compaction (pending compaction record)
        #   3. Select a candidate: contiguous WAL entries from the compaction cursor forward
        #   4. Build a single compacted blob from all candidate entries
        #   5. Upload the compacted blob to S3
        #   6. Commit via state machine: write compacted index -> delete old entries -> advance cursor
        tp = self._tp(topic, partition)
        self._validate_max_offsets(max_offsets)
        metrics = self._metrics_or_none()
        result = "error"
        started = time.perf_counter()
        if metrics is not None:
            metrics.inc_compaction_inflight()
        try:
            # 1. RECOVER PENDING APPEND: if the writer crashed mid-append,
            #    materialize its index entry before we read the index.
            self._recover_pending_append_if_needed(tp)

            # 2. RECOVER PENDING COMPACTION: if a previous compaction run
            #    crashed, resume its state machine to completion.
            recovered = self._recover_compaction_if_needed(tp)
            if recovered is not None:
                result = "recovered"
                return recovered

            # 3. SELECT CANDIDATE: scan the index from the compaction cursor
            #    and collect contiguous WAL entries to merge.
            select_started = time.perf_counter()
            try:
                candidate = self._select_candidate(tp, max_offsets=max_offsets)
            except Exception:
                self._observe_compaction_stage(
                    "select_candidate",
                    "error",
                    time.perf_counter() - select_started,
                )
                raise
            self._observe_compaction_stage(
                "select_candidate",
                "no_candidate" if candidate is None else "success",
                time.perf_counter() - select_started,
            )
            if candidate is None:
                result = "no_candidate"
                return None

            # 4. BUILD BLOB: read all candidate entries from S3, decode their
            #    payloads, and re-encode into a single compacted batch.
            compacted_blob, encoding = self._run_compaction_stage(
                "build_blob",
                lambda: self._build_compacted_blob(candidate),
            )
            compaction_id = uuid.uuid4().hex
            created_at_ms = self._now_ms()

            # 5. UPLOAD: write the compacted blob to S3.
            compacted_uri = self._run_compaction_stage(
                "write_blob",
                lambda: self._write_compacted_blob(tp, compaction_id, compacted_blob),
            )

            # 6. COMMIT: create a PendingCompaction record and drive the state
            #    machine (write index -> delete old -> advance cursor).
            pending = PendingCompaction(
                compaction_id=compaction_id,
                state=CompactionState.WRITING_COMPACTED_INDEX,
                start_offset=candidate.start_offset,
                end_offset=candidate.end_offset,
                msg_count=candidate.msg_count,
                data_key=compacted_uri,
                encoding=encoding,
                created_at_ms=created_at_ms,
                tail_start_offset=candidate.entries[-1].start_offset,
                input_entry_count=len(candidate.entries),
            )

            try:
                self._create_pending_compaction(tp, pending)
            except CompactionConflict:
                recovered = self._recover_compaction_if_needed(tp)
                if recovered is not None:
                    result = "recovered"
                    return recovered
                result = "conflict"
                return None

            finished = self._finish_pending_compaction(tp, pending)
            result = "success"
            return finished
        finally:
            if metrics is not None:
                metrics.observe_compaction_run(
                    result=result,
                    duration_seconds=time.perf_counter() - started,
                )
                metrics.dec_compaction_inflight()

    def get_partition_status(self, topic: str, partition: int) -> dict[str, Any]:
        tp = self._tp(topic, partition)
        control, _ = self._get_control(tp)
        cursor, _ = self._get_compaction_cursor(tp)
        pending_compaction, _ = self._get_pending_compaction(tp)
        return {
            "topic": tp.topic,
            "partition": tp.partition,
            "log_state": control.log_state.value,
            "sequence_counter": control.sequence_counter,
            "pending": None if control.pending is None else control.pending.to_dict(),
            "compaction_cursor": cursor.offset,
            "pending_compaction": (
                None if pending_compaction is None else pending_compaction.to_dict()
            ),
        }

    def acquire_partition_claim(
        self,
        topic: str,
        partition: int,
        *,
        compactor_id: str,
    ) -> CompactorClaim | None:
        tp = self._tp(topic, partition)
        if not isinstance(compactor_id, str) or compactor_id == "":
            raise ValueError("compactor_id must be a non-empty string")
        record = CompactorClaimRecord(
            compactor_id=compactor_id,
            claimed_at_ms=self._now_ms(),
        )
        try:
            _, version = self._oxia_put(
                "put",
                self._paths(tp).compactor_claim_key,
                self._json_bytes(record.to_dict()),
                partition_key=self._oxia_partition_key(tp),
                expected_version_id=oxia.EXPECTED_RECORD_DOES_NOT_EXIST,
                ephemeral=True,
            )
        except oxia.ex.UnexpectedVersionId:
            return None
        return CompactorClaim(
            topic=tp.topic,
            partition=tp.partition,
            compactor_id=record.compactor_id,
            claimed_at_ms=record.claimed_at_ms,
            version_id=version.version_id(),
        )

    def release_partition_claim(self, claim: CompactorClaim) -> None:
        tp = self._tp(claim.topic, claim.partition)
        try:
            self._oxia_delete(
                self._paths(tp).compactor_claim_key,
                partition_key=self._oxia_partition_key(tp),
                expected_version_id=claim.version_id,
            )
        except oxia.ex.UnexpectedVersionId:
            return

    def discover_partitions(self) -> set[TopicPartition]:
        partitions: set[TopicPartition] = set()
        start_key, end_key = partition_discovery_scan_range(self._root_prefix)
        for key, _, _ in self._oxia_range_scan(
            start_key,
            end_key,
            use_index=PARTITION_DISCOVERY_INDEX,
        ):
            tp = self._tp_from_control_key(key)
            if tp is not None:
                partitions.add(tp)
        return partitions

    def _recover_pending_append_if_needed(self, tp: TopicPartition) -> None:
        while True:
            control, version = self._get_control(tp)
            if control.pending is None:
                return
            self._materialize_pending_append(tp, control.pending)
            try:
                self._clear_pending_if_version(tp, control, version.version_id())
            except oxia.ex.UnexpectedVersionId:
                continue
            self._observe_compaction_recovery("pending_append")

    def _materialize_pending_append(self, tp: TopicPartition, pending: PendingAppend) -> str:
        return self._put_index_entry_if_missing(tp, pending.end_offset, pending.to_index_entry())

    def _recover_compaction_if_needed(self, tp: TopicPartition) -> CompactionResult | None:
        pending, _ = self._get_pending_compaction(tp)
        if pending is None:
            return None
        self._observe_compaction_recovery("pending_compaction")
        return self._finish_pending_compaction(tp, pending)

    def _finish_pending_compaction(
        self,
        tp: TopicPartition,
        pending: PendingCompaction,
    ) -> CompactionResult:
        # Drive the compaction state machine to completion. Each iteration
        # re-reads the PendingCompaction record (it may have been advanced by
        # another compactor), executes the current state's work, and CAS-
        # advances to the next state. The loop exits when the record is gone
        # or belongs to a different compaction.
        while True:
            current, _ = self._get_pending_compaction(tp)
            if current is None or current.compaction_id != pending.compaction_id:
                return self._result_from_pending(tp, pending)
            if current.state is CompactionState.WRITING_COMPACTED_INDEX:
                self._run_compaction_stage(
                    "write_index",
                    lambda: self._write_index_stage(tp, current),
                )
                continue
            if current.state is CompactionState.DELETING_OLD:
                self._run_compaction_stage(
                    "delete_old",
                    lambda: self._delete_old_stage(tp, current),
                )
                continue
            if current.state is CompactionState.UPDATING_CURSOR:
                self._run_compaction_stage(
                    "advance_cursor",
                    lambda: self._advance_compaction_cursor(tp, current.end_offset + 1),
                )
                self._run_compaction_stage(
                    "clear_pending",
                    lambda: self._clear_pending_compaction_if_matches(
                        tp,
                        current.compaction_id,
                    ),
                )
                return self._result_from_pending(tp, current)
            raise InvalidCompactionRecord(f"unsupported compaction state: {current.state}")

    def _write_index_stage(
        self,
        tp: TopicPartition,
        current: PendingCompaction,
    ) -> None:
        self._overwrite_tail_index_entry(tp, current)
        self._advance_pending_compaction_state(
            tp,
            current.compaction_id,
            CompactionState.WRITING_COMPACTED_INDEX,
            CompactionState.DELETING_OLD,
        )

    def _delete_old_stage(
        self,
        tp: TopicPartition,
        current: PendingCompaction,
    ) -> None:
        self._delete_old_entries(tp, current)
        self._advance_pending_compaction_state(
            tp,
            current.compaction_id,
            CompactionState.DELETING_OLD,
            CompactionState.UPDATING_CURSOR,
        )
        if current.input_entry_count is not None:
            self._observe_compaction_index_keys_deleted(
                max(0, current.input_entry_count - 1)
            )

    def _select_candidate(
        self,
        tp: TopicPartition,
        *,
        max_offsets: int | None,
    ) -> CompactionCandidate | None:
        # Scan the index forward from the compaction cursor and collect a run
        # of contiguous WAL entries. Stop at the first gap, non-WAL entry
        # (already compacted), or max_offsets limit. Returns None if there is
        # nothing to compact.
        control, _ = self._get_control(tp)
        cursor, _ = self._get_compaction_cursor(tp)
        high_watermark = control.sequence_counter - 1
        self._set_compaction_lag(
            tp,
            max(0, high_watermark - cursor.offset + 1),
        )
        if cursor.offset > high_watermark:
            return None

        paths = self._paths(tp)
        max_key_exclusive = paths.index_key(high_watermark + 1)
        total_count = 0
        selected: list[IndexedEntry] = []
        previous_end_offset: int | None = None

        for key, value, _ in self._oxia_range_scan(
            paths.index_key(cursor.offset),
            max_key_exclusive,
            partition_key=self._oxia_partition_key(tp),
        ):
            end_offset = self._end_offset_from_index_key(paths, key)
            entry = WalIndexEntry.from_dict(
                self._json_loads(value),
                error_type=InconsistentIndexEntry,
            )
            start_offset = self._range_start(end_offset, entry.msg_count)

            if not selected:
                if entry.entry_type is not EntryType.WAL:
                    return None
                if start_offset != cursor.offset:
                    return None
                selected.append(
                    IndexedEntry(
                        index_key=key,
                        start_offset=start_offset,
                        end_offset=end_offset,
                        entry=entry,
                    )
                )
                total_count = entry.msg_count
                previous_end_offset = end_offset
                if max_offsets is not None and total_count >= max_offsets:
                    break
                continue

            if entry.entry_type is not EntryType.WAL:
                break
            if start_offset != previous_end_offset + 1:
                break
            if max_offsets is not None and total_count + entry.msg_count > max_offsets:
                break

            selected.append(
                IndexedEntry(
                    index_key=key,
                    start_offset=start_offset,
                    end_offset=end_offset,
                    entry=entry,
                )
            )
            total_count += entry.msg_count
            previous_end_offset = end_offset

        if not selected:
            return None

        candidate = CompactionCandidate(
            start_offset=selected[0].start_offset,
            end_offset=selected[-1].end_offset,
            msg_count=total_count,
            entries=tuple(selected),
        )
        self._observe_compaction_candidate(candidate)
        return candidate

    def _build_compacted_blob(
        self,
        candidate: CompactionCandidate,
    ) -> tuple[bytes, str]:
        payloads: list[bytes] = []
        for indexed_entry in candidate.entries:
            entry_payloads = self._read_entry_payloads(indexed_entry.entry)
            if len(entry_payloads) != indexed_entry.entry.msg_count:
                raise InconsistentIndexEntry(
                    f"payload count does not match msg_count for {indexed_entry.index_key}"
                )
            payloads.extend(entry_payloads)
        if len(payloads) != candidate.msg_count:
            raise InconsistentIndexEntry("compacted payload count does not match candidate")
        blob, encoding = self._encode_batch_payloads(payloads)
        self._observe_compaction_blob(
            record_count=len(payloads),
            output_bytes=len(blob),
        )
        return blob, encoding

    def _read_entry_payloads(self, entry: WalIndexEntry) -> list[bytes]:
        if entry.byte_offset is not None and entry.byte_length is not None:
            raw = self._blob_store.get_range(
                entry.data_key,
                entry.byte_offset,
                entry.byte_length,
            )
        else:
            raw = self._blob_store.get_bytes(entry.data_key)
        self._observe_compaction_input_bytes(len(raw))
        if entry.encoding == "bytes-batch-v1":
            return self._decode_batch_payloads(raw)
        raise LeaderlessLogCompactorError(f"unsupported entry encoding: {entry.encoding}")

    def _write_compacted_blob(
        self,
        tp: TopicPartition,
        compaction_id: str,
        blob: bytes,
    ) -> str:
        key = self._paths(tp).compacted_object_key(compaction_id)
        return self._blob_store.put_bytes(key, blob)

    def _create_pending_compaction(
        self,
        tp: TopicPartition,
        pending: PendingCompaction,
    ) -> None:
        try:
            self._oxia_put(
                "put",
                self._paths(tp).compaction_key,
                self._json_bytes(pending.to_dict()),
                partition_key=self._oxia_partition_key(tp),
                expected_version_id=oxia.EXPECTED_RECORD_DOES_NOT_EXIST,
            )
        except oxia.ex.UnexpectedVersionId as exc:
            raise CompactionConflict("compaction already in progress") from exc

    def _overwrite_tail_index_entry(
        self,
        tp: TopicPartition,
        pending: PendingCompaction,
    ) -> str:
        # Only the tail index entry (keyed by end_offset) is overwritten from
        # WAL -> COMPACTED to point at the new compacted blob. The head and
        # middle entries will be deleted in the DELETING_OLD state. This keeps
        # the entry covering end_offset always present and readable throughout
        # the compaction, avoiding a window where reads would fail.
        index_key = self._paths(tp).index_key(pending.end_offset)
        desired = pending.to_index_entry()
        while True:
            _, value, version = self._oxia_get(
                index_key,
                partition_key=self._oxia_partition_key(tp),
            )
            existing = WalIndexEntry.from_dict(
                self._json_loads(value),
                error_type=InconsistentIndexEntry,
            )
            if existing == desired:
                return index_key
            if existing.entry_type is not EntryType.WAL:
                raise InconsistentIndexEntry(
                    f"expected WAL entry at {index_key} before compaction overwrite"
                )
            if not self._end_key_matches_pending_range(existing, pending):
                raise InconsistentIndexEntry(
                    f"WAL entry at {index_key} does not align with compaction range"
                )
            try:
                self._oxia_put(
                    "cas",
                    index_key,
                    self._json_bytes(desired.to_dict()),
                    partition_key=self._oxia_partition_key(tp),
                    expected_version_id=version.version_id(),
                )
                return index_key
            except oxia.ex.UnexpectedVersionId:
                continue

    def _end_key_matches_pending_range(
        self,
        existing: WalIndexEntry,
        pending: PendingCompaction,
    ) -> bool:
        existing_start_offset = self._range_start(pending.end_offset, existing.msg_count)
        if pending.tail_start_offset is not None:
            return existing_start_offset == pending.tail_start_offset
        return pending.start_offset <= existing_start_offset <= pending.end_offset

    def _advance_pending_compaction_state(
        self,
        tp: TopicPartition,
        compaction_id: str,
        expected_state: CompactionState,
        next_state: CompactionState,
    ) -> None:
        while True:
            current, version = self._get_pending_compaction(tp)
            if current is None or current.compaction_id != compaction_id:
                return
            if current.state is next_state:
                return
            if self._state_rank(current.state) > self._state_rank(next_state):
                return
            if current.state is not expected_state:
                raise InvalidCompactionRecord(
                    f"expected compaction state {expected_state.value}, got {current.state.value}"
                )
            updated = PendingCompaction(
                compaction_id=current.compaction_id,
                state=next_state,
                start_offset=current.start_offset,
                end_offset=current.end_offset,
                msg_count=current.msg_count,
                data_key=current.data_key,
                encoding=current.encoding,
                created_at_ms=current.created_at_ms,
                tail_start_offset=current.tail_start_offset,
                input_entry_count=current.input_entry_count,
            )
            try:
                self._oxia_put(
                    "cas",
                    self._paths(tp).compaction_key,
                    self._json_bytes(updated.to_dict()),
                    partition_key=self._oxia_partition_key(tp),
                    expected_version_id=version.version_id(),
                )
                return
            except oxia.ex.UnexpectedVersionId:
                continue

    def _delete_old_entries(
        self,
        tp: TopicPartition,
        pending: PendingCompaction,
    ) -> None:
        paths = self._paths(tp)
        self._oxia_delete_range(
            paths.index_key(pending.start_offset),
            paths.index_key(pending.end_offset),
            partition_key=self._oxia_partition_key(tp),
        )

    def _advance_compaction_cursor(self, tp: TopicPartition, target_offset: int) -> None:
        while True:
            cursor, version = self._get_compaction_cursor(tp)
            if cursor.offset >= target_offset:
                return
            next_cursor = CompactionCursorRecord(offset=target_offset)
            try:
                self._put_compaction_cursor(tp, next_cursor, version.version_id())
                return
            except oxia.ex.UnexpectedVersionId:
                continue

    def _clear_pending_compaction_if_matches(
        self,
        tp: TopicPartition,
        compaction_id: str,
    ) -> None:
        while True:
            current, version = self._get_pending_compaction(tp)
            if current is None:
                return
            if current.compaction_id != compaction_id:
                return
            try:
                deleted = self._oxia_delete(
                    self._paths(tp).compaction_key,
                    partition_key=self._oxia_partition_key(tp),
                    expected_version_id=version.version_id(),
                )
                if deleted:
                    self._set_pending_compaction_metric(tp, None)
                    return
            except oxia.ex.UnexpectedVersionId:
                continue

    def _result_from_pending(
        self,
        tp: TopicPartition,
        pending: PendingCompaction,
    ) -> CompactionResult:
        return CompactionResult(
            topic=tp.topic,
            partition=tp.partition,
            start_offset=pending.start_offset,
            end_offset=pending.end_offset,
            count=pending.msg_count,
            index_key=self._paths(tp).index_key(pending.end_offset),
            compacted_uri=pending.data_key,
        )

    def _put_index_entry_if_missing(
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

    def _get_control(self, tp: TopicPartition) -> tuple[ControlRecord, oxia.Version]:
        paths = self._paths(tp)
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
        _, version = self._oxia_put(
            "cas",
            self._paths(tp).control_key,
            self._json_bytes(record.to_dict()),
            partition_key=self._oxia_partition_key(tp),
            expected_version_id=expected_version_id,
        )
        return version

    def _get_compaction_cursor(
        self,
        tp: TopicPartition,
    ) -> tuple[CompactionCursorRecord, oxia.Version]:
        try:
            _, value, version = self._oxia_get(
                self._paths(tp).compaction_cursor_key,
                partition_key=self._oxia_partition_key(tp),
            )
        except oxia.ex.KeyNotFound as exc:
            raise PartitionNotInitialized(
                f"log partition {tp.topic}[{tp.partition}] is not initialized"
            ) from exc
        return (
            CompactionCursorRecord.from_dict(
                self._json_loads(value),
                error_type=LeaderlessLogCompactorError,
            ),
            version,
        )

    def _put_compaction_cursor(
        self,
        tp: TopicPartition,
        cursor: CompactionCursorRecord,
        expected_version_id: int,
    ) -> oxia.Version:
        _, version = self._oxia_put(
            "cas",
            self._paths(tp).compaction_cursor_key,
            self._json_bytes(cursor.to_dict()),
            partition_key=self._oxia_partition_key(tp),
            expected_version_id=expected_version_id,
        )
        return version

    def _get_pending_compaction(
        self,
        tp: TopicPartition,
    ) -> tuple[PendingCompaction | None, oxia.Version | None]:
        try:
            _, value, version = self._oxia_get(
                self._paths(tp).compaction_key,
                partition_key=self._oxia_partition_key(tp),
            )
        except oxia.ex.KeyNotFound:
            self._set_pending_compaction_metric(tp, None)
            return None, None
        pending = PendingCompaction.from_dict(self._json_loads(value))
        self._set_pending_compaction_metric(tp, pending)
        return pending, version

    def _oxia_get(self, key: str, **kwargs: Any) -> Any:
        started = time.perf_counter()
        result = "success"
        try:
            return self._client.get(key, **kwargs)
        except Exception as exc:
            result = self._classify_oxia_result(exc)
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
            raise
        finally:
            self._observe_oxia_operation(
                operation=operation,
                result=result,
                duration_seconds=time.perf_counter() - started,
            )

    def _oxia_delete(self, key: str, **kwargs: Any) -> bool:
        started = time.perf_counter()
        result = "success"
        try:
            deleted = self._client.delete(key, **kwargs)
            if not deleted:
                result = "not_found"
            return deleted
        except Exception as exc:
            result = self._classify_oxia_result(exc)
            raise
        finally:
            self._observe_oxia_operation(
                operation="delete",
                result=result,
                duration_seconds=time.perf_counter() - started,
            )

    def _oxia_delete_range(self, start_key: str, end_key: str, **kwargs: Any) -> None:
        started = time.perf_counter()
        result = "success"
        try:
            self._client.delete_range(start_key, end_key, **kwargs)
        except Exception as exc:
            result = self._classify_oxia_result(exc)
            raise
        finally:
            self._observe_oxia_operation(
                operation="delete_range",
                result=result,
                duration_seconds=time.perf_counter() - started,
            )

    def _oxia_range_scan(self, start_key: str, end_key: str, **kwargs: Any) -> Any:
        started = time.perf_counter()
        try:
            iterator = self._client.range_scan(start_key, end_key, **kwargs)
        except Exception as exc:
            self._observe_oxia_operation(
                operation="range_scan",
                result=self._classify_oxia_result(exc),
                duration_seconds=time.perf_counter() - started,
            )
            raise

        def instrumented() -> Any:
            result = "success"
            try:
                for item in iterator:
                    yield item
            except Exception as exc:
                result = self._classify_oxia_result(exc)
                raise
            finally:
                self._observe_oxia_operation(
                    operation="range_scan",
                    result=result,
                    duration_seconds=time.perf_counter() - started,
                )

        return instrumented()

    def _observe_oxia_operation(
        self,
        *,
        operation: str,
        result: str,
        duration_seconds: float,
    ) -> None:
        metrics = getattr(self, "_metrics", None)
        if metrics is None:
            return
        metrics.observe_oxia_operation(
            operation=operation,
            result=result,
            duration_seconds=duration_seconds,
        )

    def _metrics_or_none(self) -> LeaderlessLogMetrics | None:
        return getattr(self, "_metrics", None)

    def _run_compaction_stage(self, stage: str, func: Callable[[], _T]) -> _T:
        started = time.perf_counter()
        result = "success"
        try:
            return func()
        except Exception:
            result = "error"
            raise
        finally:
            self._observe_compaction_stage(
                stage,
                result,
                time.perf_counter() - started,
            )

    def _observe_compaction_stage(
        self,
        stage: str,
        result: str,
        duration_seconds: float,
    ) -> None:
        metrics = self._metrics_or_none()
        if metrics is None:
            return
        metrics.observe_compaction_stage(
            stage=stage,
            result=result,
            duration_seconds=duration_seconds,
        )

    def _set_compaction_lag(self, tp: TopicPartition, lag_offsets: int) -> None:
        metrics = self._metrics_or_none()
        if metrics is None:
            return
        metrics.set_compaction_lag(
            topic=tp.topic,
            partition=tp.partition,
            lag_offsets=lag_offsets,
        )

    def _set_pending_compaction_metric(
        self,
        tp: TopicPartition,
        pending: PendingCompaction | None,
    ) -> None:
        metrics = self._metrics_or_none()
        if metrics is None:
            return
        if pending is None:
            metrics.set_compaction_pending_state(
                topic=tp.topic,
                partition=tp.partition,
                state=None,
            )
            return
        metrics.set_compaction_pending_state(
            topic=tp.topic,
            partition=tp.partition,
            state=pending.state.value,
            created_at_ms=pending.created_at_ms,
        )

    def _observe_compaction_recovery(self, kind: str) -> None:
        metrics = self._metrics_or_none()
        if metrics is None:
            return
        metrics.observe_compaction_recovery(kind=kind)

    def _observe_compaction_candidate(self, candidate: CompactionCandidate) -> None:
        metrics = self._metrics_or_none()
        if metrics is None:
            return
        metrics.observe_compaction_candidate(
            entry_count=len(candidate.entries),
            record_count=candidate.msg_count,
            span_offsets=candidate.end_offset - candidate.start_offset + 1,
        )

    def _observe_compaction_input_bytes(self, size_bytes: int) -> None:
        metrics = self._metrics_or_none()
        if metrics is None:
            return
        metrics.observe_compaction_input_bytes(size_bytes)

    def _observe_compaction_blob(
        self,
        *,
        record_count: int,
        output_bytes: int,
    ) -> None:
        metrics = self._metrics_or_none()
        if metrics is None:
            return
        metrics.observe_compaction_blob(
            record_count=record_count,
            output_bytes=output_bytes,
        )

    def _observe_compaction_index_keys_deleted(self, count: int) -> None:
        metrics = self._metrics_or_none()
        if metrics is None:
            return
        metrics.observe_compaction_index_keys_deleted(count)

    @staticmethod
    def _classify_oxia_result(exc: Exception) -> str:
        if isinstance(exc, oxia.ex.KeyNotFound):
            return "not_found"
        if isinstance(exc, oxia.ex.UnexpectedVersionId):
            return "version_mismatch"
        return "error"

    @staticmethod
    def _encode_batch_payloads(payloads: list[bytes]) -> tuple[bytes, str]:
        return encode_batch_payloads(payloads)

    @staticmethod
    def _decode_batch_payloads(raw: bytes) -> list[bytes]:
        try:
            return decode_batch_payloads(raw)
        except ValueError as exc:
            raise LeaderlessLogCompactorError(str(exc)) from exc

    @staticmethod
    def _normalize_payload(payload: bytes) -> bytes:
        return normalize_payload(payload)

    @staticmethod
    def _json_bytes(payload: dict[str, Any]) -> bytes:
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

    @staticmethod
    def _state_rank(state: CompactionState) -> int:
        return {
            CompactionState.WRITING_COMPACTED_INDEX: 1,
            CompactionState.DELETING_OLD: 2,
            CompactionState.UPDATING_CURSOR: 3,
        }[state]

    @staticmethod
    def _range_start(end_offset: int, msg_count: int) -> int:
        return end_offset - msg_count + 1

    @staticmethod
    def _root_prefix_scan_range(root_prefix: str) -> tuple[str, str]:
        normalized = root_prefix.rstrip("/")
        return f"{normalized}/", f"{normalized}0"

    def _end_offset_from_index_key(self, paths: TopicPartitionPaths, key: str) -> int:
        prefix = f"{paths.index_prefix}/"
        if not key.startswith(prefix):
            raise InconsistentIndexEntry(f"unexpected index key: {key}")
        return int(key[len(prefix) :])

    def _tp_from_control_key(self, key: str) -> TopicPartition | None:
        normalized_root = self._root_prefix.rstrip("/")
        prefix = f"{normalized_root}/"
        suffix = "/meta/control"
        if not key.startswith(prefix) or not key.endswith(suffix):
            return None
        relative = key[len(prefix) : -len(suffix)]
        parts = relative.split("/")
        if len(parts) != 3 or parts[1] != "partitions":
            return None
        topic = parts[0]
        if topic == "":
            return None
        try:
            partition = int(parts[2])
        except ValueError:
            return None
        if partition < 0:
            return None
        return TopicPartition(topic=topic, partition=partition)

    @staticmethod
    def _validate_max_offsets(max_offsets: int | None) -> None:
        if max_offsets is None:
            return
        if isinstance(max_offsets, bool) or not isinstance(max_offsets, int) or max_offsets <= 0:
            raise ValueError("max_offsets must be a positive integer")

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


__all__ = [
    "BlobStore",
    "CompactionCandidate",
    "CompactionConflict",
    "CompactionCursorRecord",
    "CompactorClaim",
    "CompactorClaimRecord",
    "CompactionResult",
    "CompactionState",
    "ControlRecord",
    "EntryType",
    "InconsistentIndexEntry",
    "InvalidCompactorClaimRecord",
    "InvalidCompactionRecord",
    "InvalidControlRecord",
    "IndexedEntry",
    "LeaderlessLogCompactor",
    "LeaderlessLogCompactorError",
    "LogState",
    "PartitionNotInitialized",
    "PendingAppend",
    "PendingCompaction",
    "S3ClientConfig",
    "S3BlobStore",
    "S3ObjectStoreConfig",
    "TopicPartition",
    "TopicPartitionPaths",
    "WalIndexEntry",
]
