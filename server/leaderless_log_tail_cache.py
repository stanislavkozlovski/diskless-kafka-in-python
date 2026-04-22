from __future__ import annotations

import bisect
import json
import os
import struct
import threading
import time
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import quote

from .leaderless_log_common import TopicPartition


DEFAULT_TAIL_CACHE_MAX_BYTES = 512 * 1024 * 1024
_FILE_CACHE_MAGIC = b"LLOGTLC1"
_FILE_CACHE_HEADER = struct.Struct(">8sQI")
_FILE_CACHE_RECORD_LENGTH = struct.Struct(">I")
TailCacheSegmentInput = tuple[str, int, int, list[bytes]]


@dataclass(frozen=True)
class TailCacheRecord:
    offset: int
    payload: bytes


@dataclass(frozen=True)
class TailCacheRead:
    high_watermark: int
    next_fetch_offset: int
    records: tuple[TailCacheRecord, ...]
    payload_bytes: int


@dataclass
class _TailCacheSegment:
    tp: TopicPartition
    start_offset: int
    payloads: tuple[bytes, ...]
    payload_bytes: int
    removed: bool = False

    @property
    def end_offset(self) -> int:
        return self.start_offset + len(self.payloads) - 1


@dataclass
class _PartitionTail:
    segments: list[_TailCacheSegment] = field(default_factory=list)
    high_watermark: int = 0


class BrokerTailCache:
    def __init__(self, *, max_bytes: int = DEFAULT_TAIL_CACHE_MAX_BYTES) -> None:
        if max_bytes < 0:
            raise ValueError("max_bytes must be >= 0")
        self._max_bytes = max_bytes
        self._lock = threading.Lock()
        self._partitions: dict[TopicPartition, _PartitionTail] = {}
        self._global_order: deque[_TailCacheSegment] = deque()
        self._total_bytes = 0

    @classmethod
    def from_env(cls) -> "BrokerTailCache | None":
        max_bytes = _non_negative_int_env(
            "LLOG_TAIL_CACHE_MAX_BYTES",
            DEFAULT_TAIL_CACHE_MAX_BYTES,
        )
        if max_bytes == 0:
            return None
        return cls(max_bytes=max_bytes)

    @property
    def max_bytes(self) -> int:
        return self._max_bytes

    def append_records(
        self,
        topic: str,
        partition: int,
        start_offset: int,
        payloads: list[bytes],
    ) -> None:
        self.append_record_segments([(topic, partition, start_offset, payloads)])

    def append_record_segments(self, segments: list[TailCacheSegmentInput]) -> None:
        if self._max_bytes == 0 or not segments:
            return
        prepared: list[_TailCacheSegment] = []
        for topic, partition, start_offset, payloads in segments:
            if not payloads:
                continue
            if start_offset <= 0:
                raise ValueError("start_offset must be > 0")
            tp = TopicPartition(topic=topic, partition=partition)
            copied = tuple(bytes(payload) for payload in payloads)
            prepared.append(
                _TailCacheSegment(
                    tp=tp,
                    start_offset=start_offset,
                    payloads=copied,
                    payload_bytes=sum(len(payload) for payload in copied),
                )
            )
        if not prepared:
            return

        with self._lock:
            for segment in prepared:
                partition_tail = self._partitions.setdefault(segment.tp, _PartitionTail())
                starts = [existing.start_offset for existing in partition_tail.segments]
                partition_tail.segments.insert(
                    bisect.bisect_left(starts, segment.start_offset),
                    segment,
                )
                partition_tail.high_watermark = max(
                    partition_tail.high_watermark,
                    segment.end_offset,
                )
                self._global_order.append(segment)
                self._total_bytes += segment.payload_bytes
            self._evict_locked()

    def read_records(
        self,
        topic: str,
        partition: int,
        fetch_offset: int,
        max_bytes: int,
    ) -> TailCacheRead | None:
        if self._max_bytes == 0 or fetch_offset <= 0:
            return None
        tp = TopicPartition(topic=topic, partition=partition)
        with self._lock:
            partition_tail = self._partitions.get(tp)
            if partition_tail is None or not partition_tail.segments:
                return None
            if fetch_offset > partition_tail.high_watermark:
                return TailCacheRead(
                    high_watermark=partition_tail.high_watermark,
                    next_fetch_offset=fetch_offset,
                    records=(),
                    payload_bytes=0,
                )

            start_index = self._find_segment_index(partition_tail.segments, fetch_offset)
            if start_index is None:
                return None

            records: list[TailCacheRecord] = []
            payload_bytes = 0
            next_offset = fetch_offset
            for segment in partition_tail.segments[start_index:]:
                if segment.removed:
                    continue
                if next_offset < segment.start_offset:
                    break
                if next_offset > segment.end_offset:
                    continue
                payload_index = next_offset - segment.start_offset
                for payload in segment.payloads[payload_index:]:
                    record_size = len(payload)
                    if records and payload_bytes + record_size > max_bytes:
                        return TailCacheRead(
                            high_watermark=partition_tail.high_watermark,
                            next_fetch_offset=next_offset,
                            records=tuple(records),
                            payload_bytes=payload_bytes,
                        )
                    records.append(TailCacheRecord(offset=next_offset, payload=payload))
                    payload_bytes += record_size
                    next_offset += 1
                if next_offset != segment.end_offset + 1:
                    break

            if not records:
                return None
            return TailCacheRead(
                high_watermark=partition_tail.high_watermark,
                next_fetch_offset=next_offset,
                records=tuple(records),
                payload_bytes=payload_bytes,
            )

    @staticmethod
    def _find_segment_index(
        segments: list[_TailCacheSegment],
        fetch_offset: int,
    ) -> int | None:
        for index, segment in enumerate(segments):
            if segment.removed:
                continue
            if segment.start_offset <= fetch_offset <= segment.end_offset:
                return index
            if segment.start_offset > fetch_offset:
                return None
        return None

    def _evict_locked(self) -> None:
        while self._total_bytes > self._max_bytes and self._global_order:
            segment = self._global_order.popleft()
            if segment.removed:
                continue
            segment.removed = True
            self._total_bytes -= segment.payload_bytes
            partition_tail = self._partitions.get(segment.tp)
            if partition_tail is None:
                continue
            partition_tail.segments = [
                existing
                for existing in partition_tail.segments
                if existing is not segment and not existing.removed
            ]
            if not partition_tail.segments:
                del self._partitions[segment.tp]


class FileBackedTailCache:
    """Cross-process tail cache backed by local filesystem files.

    Segment files are immutable and manifests are replaced atomically, so readers
    can race with writers and treat misses as normal cache misses.
    """

    def __init__(
        self,
        directory: str | os.PathLike[str],
        *,
        max_bytes: int = DEFAULT_TAIL_CACHE_MAX_BYTES,
    ) -> None:
        if max_bytes < 0:
            raise ValueError("max_bytes must be >= 0")
        self._directory = Path(directory)
        self._max_bytes = max_bytes
        self._directory.mkdir(parents=True, exist_ok=True)
        self._lock_path = self._directory / ".tail-cache.lock"

    @property
    def max_bytes(self) -> int:
        return self._max_bytes

    def append_records(
        self,
        topic: str,
        partition: int,
        start_offset: int,
        payloads: list[bytes],
    ) -> None:
        self.append_record_segments([(topic, partition, start_offset, payloads)])

    def append_record_segments(self, segments: list[TailCacheSegmentInput]) -> None:
        if self._max_bytes == 0 or not segments:
            return
        prepared: list[tuple[TopicPartition, Path, int, tuple[bytes, ...], dict[str, Any]]] = []
        for topic, partition, start_offset, payloads in segments:
            if not payloads:
                continue
            if start_offset <= 0:
                raise ValueError("start_offset must be > 0")
            tp = TopicPartition(topic=topic, partition=partition)
            copied = tuple(bytes(payload) for payload in payloads)
            end_offset = start_offset + len(copied) - 1
            payload_bytes = sum(len(payload) for payload in copied)
            created_ns = time.time_ns()
            partition_dir = self._partition_dir(tp)
            segment_name = f"{start_offset:020d}-{end_offset:020d}-{created_ns:020d}.seg"
            segment = {
                "created_ns": created_ns,
                "end_offset": end_offset,
                "file": segment_name,
                "payload_bytes": payload_bytes,
                "start_offset": start_offset,
            }
            prepared.append((tp, partition_dir / segment_name, start_offset, copied, segment))
        if not prepared:
            return

        with self._exclusive_lock():
            manifests: dict[TopicPartition, dict[str, Any]] = {}
            for tp, segment_path, start_offset, copied, segment in prepared:
                segment_path.parent.mkdir(parents=True, exist_ok=True)
                self._write_segment_atomic(segment_path, start_offset, copied)
                manifest = manifests.setdefault(tp, self._load_manifest(tp))
                manifest["high_watermark"] = max(
                    int(manifest.get("high_watermark") or 0),
                    int(segment["end_offset"]),
                )
                manifest_segments = [
                    existing
                    for existing in manifest.get("segments", [])
                    if not (
                        int(existing.get("start_offset", -1)) == int(segment["start_offset"])
                        and int(existing.get("end_offset", -1)) == int(segment["end_offset"])
                    )
                ]
                manifest_segments.append(segment)
                manifest["segments"] = sorted(
                    manifest_segments,
                    key=lambda item: int(item["start_offset"]),
                )
            for tp, manifest in manifests.items():
                self._write_manifest_atomic(tp, manifest)
            self._evict_locked()

    def read_records(
        self,
        topic: str,
        partition: int,
        fetch_offset: int,
        max_bytes: int,
    ) -> TailCacheRead | None:
        if self._max_bytes == 0 or fetch_offset <= 0:
            return None
        tp = TopicPartition(topic=topic, partition=partition)
        manifest = self._load_manifest(tp)
        high_watermark = int(manifest.get("high_watermark") or 0)
        segments = manifest.get("segments", [])
        if fetch_offset > high_watermark and high_watermark > 0:
            return TailCacheRead(
                high_watermark=high_watermark,
                next_fetch_offset=fetch_offset,
                records=(),
                payload_bytes=0,
            )
        if not segments:
            return None

        start_index = self._find_segment_index(segments, fetch_offset)
        if start_index is None:
            return None

        records: list[TailCacheRecord] = []
        payload_bytes = 0
        next_offset = fetch_offset
        for segment in segments[start_index:]:
            segment_start = int(segment["start_offset"])
            segment_end = int(segment["end_offset"])
            if next_offset < segment_start:
                break
            if next_offset > segment_end:
                continue
            payloads = self._read_segment_payloads(tp, segment)
            if payloads is None:
                break
            payload_index = next_offset - segment_start
            for payload in payloads[payload_index:]:
                record_size = len(payload)
                if records and payload_bytes + record_size > max_bytes:
                    return TailCacheRead(
                        high_watermark=high_watermark,
                        next_fetch_offset=next_offset,
                        records=tuple(records),
                        payload_bytes=payload_bytes,
                    )
                records.append(TailCacheRecord(offset=next_offset, payload=payload))
                payload_bytes += record_size
                next_offset += 1
            if next_offset != segment_end + 1:
                break

        if not records:
            return None
        return TailCacheRead(
            high_watermark=high_watermark,
            next_fetch_offset=next_offset,
            records=tuple(records),
            payload_bytes=payload_bytes,
        )

    def _partition_dir(self, tp: TopicPartition) -> Path:
        return self._directory / quote(tp.topic, safe="") / str(tp.partition)

    def _manifest_path(self, tp: TopicPartition) -> Path:
        return self._partition_dir(tp) / "manifest.json"

    def _load_manifest(self, tp: TopicPartition) -> dict[str, Any]:
        path = self._manifest_path(tp)
        try:
            raw = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return {
                "high_watermark": 0,
                "partition": tp.partition,
                "segments": [],
                "topic": tp.topic,
                "version": 1,
            }
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            return {
                "high_watermark": 0,
                "partition": tp.partition,
                "segments": [],
                "topic": tp.topic,
                "version": 1,
            }
        if not isinstance(payload, dict):
            return {
                "high_watermark": 0,
                "partition": tp.partition,
                "segments": [],
                "topic": tp.topic,
                "version": 1,
            }
        segments = payload.get("segments")
        if not isinstance(segments, list):
            payload["segments"] = []
        return payload

    def _write_manifest_atomic(self, tp: TopicPartition, manifest: dict[str, Any]) -> None:
        path = self._manifest_path(tp)
        path.parent.mkdir(parents=True, exist_ok=True)
        body = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")
        self._write_bytes_atomic(path, body)

    @staticmethod
    def _write_segment_atomic(
        path: Path,
        start_offset: int,
        payloads: tuple[bytes, ...],
    ) -> None:
        chunks = [
            _FILE_CACHE_HEADER.pack(_FILE_CACHE_MAGIC, start_offset, len(payloads)),
        ]
        for payload in payloads:
            chunks.append(_FILE_CACHE_RECORD_LENGTH.pack(len(payload)))
            chunks.append(payload)
        FileBackedTailCache._write_bytes_atomic(path, b"".join(chunks))

    @staticmethod
    def _write_bytes_atomic(path: Path, body: bytes) -> None:
        tmp_path = path.with_name(
            f"{path.name}.tmp-{os.getpid()}-{threading.get_ident()}-{time.time_ns()}"
        )
        try:
            with tmp_path.open("xb") as handle:
                handle.write(body)
            os.replace(tmp_path, path)
        finally:
            try:
                tmp_path.unlink()
            except FileNotFoundError:
                pass

    def _read_segment_payloads(
        self,
        tp: TopicPartition,
        segment: dict[str, Any],
    ) -> tuple[bytes, ...] | None:
        path = self._partition_dir(tp) / str(segment.get("file", ""))
        try:
            body = path.read_bytes()
        except (FileNotFoundError, OSError):
            return None
        try:
            magic, start_offset, count = _FILE_CACHE_HEADER.unpack_from(body, 0)
        except struct.error:
            return None
        if magic != _FILE_CACHE_MAGIC or start_offset != int(segment["start_offset"]):
            return None
        cursor = _FILE_CACHE_HEADER.size
        payloads: list[bytes] = []
        try:
            for _ in range(count):
                (length,) = _FILE_CACHE_RECORD_LENGTH.unpack_from(body, cursor)
                cursor += _FILE_CACHE_RECORD_LENGTH.size
                payload = body[cursor : cursor + length]
                if len(payload) != length:
                    return None
                payloads.append(bytes(payload))
                cursor += length
        except struct.error:
            return None
        return tuple(payloads)

    @staticmethod
    def _find_segment_index(
        segments: list[dict[str, Any]],
        fetch_offset: int,
    ) -> int | None:
        for index, segment in enumerate(segments):
            start_offset = int(segment["start_offset"])
            end_offset = int(segment["end_offset"])
            if start_offset <= fetch_offset <= end_offset:
                return index
            if start_offset > fetch_offset:
                return None
        return None

    def _evict_locked(self) -> None:
        manifests: dict[Path, dict[str, Any]] = {}
        dirty_manifests: set[Path] = set()
        candidates: list[tuple[int, Path, dict[str, Any]]] = []
        total_bytes = 0

        for manifest_path in self._directory.glob("*/*/manifest.json"):
            manifest = self._load_manifest_from_path(manifest_path)
            if manifest is None:
                continue
            manifests[manifest_path] = manifest
            partition_dir = manifest_path.parent
            retained_segments = []
            changed = False
            for segment in manifest.get("segments", []):
                segment_path = partition_dir / str(segment.get("file", ""))
                if not segment_path.exists():
                    changed = True
                    continue
                retained_segments.append(segment)
                payload_bytes = int(segment.get("payload_bytes") or 0)
                total_bytes += payload_bytes
                candidates.append(
                    (
                        int(segment.get("created_ns") or 0),
                        manifest_path,
                        segment,
                    )
                )
            if changed:
                manifest["segments"] = retained_segments
                dirty_manifests.add(manifest_path)

        if total_bytes <= self._max_bytes:
            for manifest_path in dirty_manifests:
                manifest = manifests[manifest_path]
                self._write_manifest_path_atomic(manifest_path, manifest)
            return

        for _, manifest_path, segment in sorted(candidates, key=lambda item: item[0]):
            if total_bytes <= self._max_bytes:
                break
            manifest = manifests[manifest_path]
            partition_dir = manifest_path.parent
            segment_path = partition_dir / str(segment.get("file", ""))
            try:
                segment_path.unlink()
            except FileNotFoundError:
                pass
            total_bytes -= int(segment.get("payload_bytes") or 0)
            manifest["segments"] = [
                existing
                for existing in manifest.get("segments", [])
                if existing.get("file") != segment.get("file")
            ]
            dirty_manifests.add(manifest_path)

        for manifest_path in dirty_manifests:
            manifest = manifests[manifest_path]
            self._write_manifest_path_atomic(manifest_path, manifest)

    @staticmethod
    def _load_manifest_from_path(path: Path) -> dict[str, Any] | None:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (FileNotFoundError, json.JSONDecodeError):
            return None
        if not isinstance(payload, dict):
            return None
        segments = payload.get("segments")
        if not isinstance(segments, list):
            payload["segments"] = []
        return payload

    @staticmethod
    def _write_manifest_path_atomic(path: Path, manifest: dict[str, Any]) -> None:
        body = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")
        FileBackedTailCache._write_bytes_atomic(path, body)

    @contextmanager
    def _exclusive_lock(self) -> Iterator[None]:
        import fcntl

        self._lock_path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock_path.open("a+b") as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def build_tail_cache_from_env(
    *,
    enable_memory: bool,
) -> BrokerTailCache | FileBackedTailCache | None:
    max_bytes = _non_negative_int_env(
        "LLOG_TAIL_CACHE_MAX_BYTES",
        DEFAULT_TAIL_CACHE_MAX_BYTES,
    )
    if max_bytes == 0:
        return None
    cache_dir = os.environ.get("LLOG_TAIL_CACHE_DIR")
    if cache_dir is not None and cache_dir.strip() != "":
        return FileBackedTailCache(cache_dir, max_bytes=max_bytes)
    if enable_memory:
        return BrokerTailCache(max_bytes=max_bytes)
    return None


def _non_negative_int_env(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    parsed = int(raw)
    if parsed < 0:
        raise ValueError(f"{name} must be >= 0")
    return parsed


__all__ = [
    "BrokerTailCache",
    "FileBackedTailCache",
    "DEFAULT_TAIL_CACHE_MAX_BYTES",
    "TailCacheRead",
    "TailCacheRecord",
    "build_tail_cache_from_env",
]
