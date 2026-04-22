from __future__ import annotations

import base64
import os
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable, Protocol

from .leaderless_log_common import ControlRecord
from .leaderless_log_metrics import LeaderlessLogMetrics
from .leaderless_log_reader import (
    BlobNotFound,
    InconsistentReadState,
    LeaderlessLogReader,
    LeaderlessLogReaderError,
    MalformedWalBlob,
    OffsetOutOfRange,
    PartitionNotInitialized,
    ResolvedEntry,
    UnsupportedEncoding,
    UnsupportedEntryType,
)
from .leaderless_log_tail_cache import TailCacheRead


DEFAULT_CONSUMER_READ_WORKERS = 32
DEFAULT_CONSUMER_INFLIGHT_MULTIPLIER = 4
DEFAULT_CONSUMER_MAX_WAIT_MS_CAP = 5_000
DEFAULT_CONSUMER_POLL_INTERVAL_MS = 50
DEFAULT_CONSUMER_DEFAULT_MAX_BYTES = 50 * 1024 * 1024
DEFAULT_CONSUMER_DEFAULT_PARTITION_MAX_BYTES = 1024 * 1024


class ConsumeRequestValidationError(Exception):
    pass


class ConsumeBackpressureRejected(Exception):
    pass


_KNOWN_READER_ERRORS: tuple[type[LeaderlessLogReaderError], ...] = (
    PartitionNotInitialized,
    OffsetOutOfRange,
    InconsistentReadState,
    BlobNotFound,
    MalformedWalBlob,
    UnsupportedEncoding,
    UnsupportedEntryType,
)


@dataclass(frozen=True)
class ConsumeBatch:
    topic: str
    partition: int
    fetch_offset: int
    partition_max_bytes: int


@dataclass(frozen=True)
class ConsumeRequest:
    batches: tuple[ConsumeBatch, ...]
    max_wait_ms: int
    min_bytes: int
    max_bytes: int


@dataclass
class ConsumeResultItem:
    topic: str
    partition: int
    ok: bool
    high_watermark: int | None = None
    start_offset: int | None = None
    end_offset: int | None = None
    next_fetch_offset: int | None = None
    record_count: int = 0
    records: list[dict[str, Any]] = field(default_factory=list)
    bytes_returned: int = 0
    error_type: str | None = None
    error: str | None = None
    tail_waiter: bool = False

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "topic": self.topic,
            "partition": self.partition,
            "ok": self.ok,
        }
        if self.high_watermark is not None:
            data["high_watermark"] = self.high_watermark
        if self.ok:
            data.update(
                start_offset=self.start_offset,
                end_offset=self.end_offset,
                next_fetch_offset=self.next_fetch_offset,
                record_count=self.record_count,
                records=self.records,
            )
            return data
        data.update(
            error_type=self.error_type,
            error=self.error,
        )
        return data


@dataclass
class _PartitionPlan:
    index: int
    topic: str
    partition: int
    fetch_offset: int
    partition_max_bytes: int
    high_watermark: int
    snapshot_stop_before: int
    entries: list[ResolvedEntry]


def parse_consume_request(
    payload: Any,
    *,
    default_partition_max_bytes: int = DEFAULT_CONSUMER_DEFAULT_PARTITION_MAX_BYTES,
    default_max_bytes: int = DEFAULT_CONSUMER_DEFAULT_MAX_BYTES,
    max_wait_ms_cap: int = DEFAULT_CONSUMER_MAX_WAIT_MS_CAP,
) -> ConsumeRequest:
    if not isinstance(payload, dict):
        raise ConsumeRequestValidationError("request body must be a JSON object")

    raw_batches = payload.get("topic_partitions")
    if not isinstance(raw_batches, list) or not raw_batches:
        raise ConsumeRequestValidationError("topic_partitions must be a non-empty list")

    batches: list[ConsumeBatch] = []
    for index, raw in enumerate(raw_batches):
        batches.append(
            _parse_consume_batch(
                raw,
                index,
                default_partition_max_bytes=default_partition_max_bytes,
            )
        )

    max_wait_ms = _parse_optional_non_negative_int(
        payload.get("max_wait_ms"),
        field="max_wait_ms",
        default=0,
    )
    if max_wait_ms > max_wait_ms_cap:
        max_wait_ms = max_wait_ms_cap

    min_bytes = _parse_optional_non_negative_int(
        payload.get("min_bytes"),
        field="min_bytes",
        default=1,
    )

    max_bytes_value = payload.get("max_bytes")
    if max_bytes_value is None:
        max_bytes = default_max_bytes
    else:
        if (
            isinstance(max_bytes_value, bool)
            or not isinstance(max_bytes_value, int)
            or max_bytes_value <= 0
        ):
            raise ConsumeRequestValidationError("max_bytes must be a positive integer")
        max_bytes = max_bytes_value

    return ConsumeRequest(
        batches=tuple(batches),
        max_wait_ms=max_wait_ms,
        min_bytes=min_bytes,
        max_bytes=max_bytes,
    )


def _parse_consume_batch(
    raw: Any,
    index: int,
    *,
    default_partition_max_bytes: int,
) -> ConsumeBatch:
    if not isinstance(raw, dict):
        raise ConsumeRequestValidationError(f"topic_partitions[{index}] must be an object")

    topic = raw.get("topic")
    if not isinstance(topic, str) or topic == "":
        raise ConsumeRequestValidationError(
            f"topic_partitions[{index}].topic must be a non-empty string"
        )

    partition = raw.get("partition")
    if isinstance(partition, bool) or not isinstance(partition, int) or partition < 0:
        raise ConsumeRequestValidationError(
            f"topic_partitions[{index}].partition must be a non-negative integer"
        )

    fetch_offset = raw.get("fetch_offset")
    if (
        isinstance(fetch_offset, bool)
        or not isinstance(fetch_offset, int)
        or fetch_offset < 1
    ):
        raise ConsumeRequestValidationError(
            f"topic_partitions[{index}].fetch_offset must be an integer >= 1"
        )

    partition_max_bytes_value = raw.get("partition_max_bytes")
    if partition_max_bytes_value is None:
        partition_max_bytes = default_partition_max_bytes
    else:
        if (
            isinstance(partition_max_bytes_value, bool)
            or not isinstance(partition_max_bytes_value, int)
            or partition_max_bytes_value <= 0
        ):
            raise ConsumeRequestValidationError(
                f"topic_partitions[{index}].partition_max_bytes must be a positive integer"
            )
        partition_max_bytes = partition_max_bytes_value

    return ConsumeBatch(
        topic=topic,
        partition=partition,
        fetch_offset=fetch_offset,
        partition_max_bytes=partition_max_bytes,
    )


def _parse_optional_non_negative_int(value: Any, *, field: str, default: int) -> int:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ConsumeRequestValidationError(f"{field} must be a non-negative integer")
    return value


def _encode_record(payload: bytes) -> dict[str, Any]:
    try:
        return {"payload": payload.decode("utf-8")}
    except UnicodeDecodeError:
        return {"base64": base64.b64encode(payload).decode("ascii")}


class ConsumeReaderLike(Protocol):
    def get_control_record(self, topic: str, partition: int) -> ControlRecord: ...

    def iter_index_entries(
        self,
        topic: str,
        partition: int,
        start_offset: int,
        stop_before: int,
    ) -> Any: ...

    def read_blob(self, entry: ResolvedEntry) -> bytes: ...

    def read_blob_full(self, data_key: str) -> bytes: ...

    def decode_record(
        self,
        entry: ResolvedEntry,
        offset: int,
        blob: bytes,
    ) -> bytes: ...


class ConsumeTailCacheLike(Protocol):
    def read_records(
        self,
        topic: str,
        partition: int,
        fetch_offset: int,
        max_bytes: int,
    ) -> TailCacheRead | None: ...


class BrokerConsumeService:
    def __init__(
        self,
        reader: ConsumeReaderLike,
        *,
        metrics: LeaderlessLogMetrics | None = None,
        tail_cache: ConsumeTailCacheLike | None = None,
        max_workers: int = DEFAULT_CONSUMER_READ_WORKERS,
        inflight_multiplier: int = DEFAULT_CONSUMER_INFLIGHT_MULTIPLIER,
        poll_interval_seconds: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_workers <= 0:
            raise ValueError("max_workers must be > 0")
        if inflight_multiplier <= 0:
            raise ValueError("inflight_multiplier must be > 0")
        self._reader = reader
        self._metrics = metrics
        self._tail_cache = tail_cache
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix="consume-worker",
        )
        self._inflight_semaphore = threading.BoundedSemaphore(
            max_workers * inflight_multiplier
        )
        self._poll_interval_seconds = (
            DEFAULT_CONSUMER_POLL_INTERVAL_MS / 1000.0
            if poll_interval_seconds is None
            else poll_interval_seconds
        )
        self._clock = clock
        self._sleeper = sleeper
        self._closed = False

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._executor.shutdown(wait=False, cancel_futures=True)

    @classmethod
    def from_env(
        cls,
        reader: ConsumeReaderLike,
        *,
        metrics: LeaderlessLogMetrics | None = None,
        tail_cache: ConsumeTailCacheLike | None = None,
    ) -> "BrokerConsumeService":
        return cls(
            reader,
            metrics=metrics,
            tail_cache=tail_cache,
            max_workers=_int_env(
                "LLOG_CONSUMER_READ_WORKERS",
                DEFAULT_CONSUMER_READ_WORKERS,
            ),
            inflight_multiplier=_int_env(
                "LLOG_CONSUMER_INFLIGHT_MULTIPLIER",
                DEFAULT_CONSUMER_INFLIGHT_MULTIPLIER,
            ),
            poll_interval_seconds=_int_env(
                "LLOG_CONSUMER_POLL_INTERVAL_MS",
                DEFAULT_CONSUMER_POLL_INTERVAL_MS,
            )
            / 1000.0,
        )

    def consume(self, request: ConsumeRequest) -> dict[str, Any]:
        if self._closed:
            raise RuntimeError("BrokerConsumeService is closed")
        if not self._inflight_semaphore.acquire(blocking=False):
            if self._metrics is not None:
                self._metrics.observe_consume_backpressure_rejection()
            raise ConsumeBackpressureRejected("consume backpressure")
        long_poll_tracked = False
        if self._metrics is not None and request.max_wait_ms > 0:
            self._metrics.inc_consume_long_poll_waiter()
            long_poll_tracked = True
        started = self._clock()
        try:
            response = self._consume_loop(request)
            if self._metrics is not None:
                duration = max(0.0, self._clock() - started)
                self._metrics.observe_consume_request(
                    duration_seconds=duration,
                    response=response,
                )
            return response
        finally:
            if long_poll_tracked and self._metrics is not None:
                self._metrics.dec_consume_long_poll_waiter()
            self._inflight_semaphore.release()

    def _consume_loop(self, request: ConsumeRequest) -> dict[str, Any]:
        results: list[ConsumeResultItem] = [
            ConsumeResultItem(topic=batch.topic, partition=batch.partition, ok=True)
            for batch in request.batches
        ]
        per_partition_state: list[dict[str, Any]] = [
            {
                "fetch_offset": batch.fetch_offset,
                "partition_max_bytes": batch.partition_max_bytes,
                "bytes_used": 0,
                "done": False,
            }
            for batch in request.batches
        ]
        total_bytes = 0
        deadline = self._clock() + max(0.0, request.max_wait_ms / 1000.0)
        long_poll_satisfied = False
        first_pass = True

        while True:
            cached_bytes, cache_complete = self._consume_from_tail_cache(
                request,
                results,
                per_partition_state,
                total_bytes,
            )
            total_bytes += cached_bytes
            if total_bytes >= request.min_bytes:
                long_poll_satisfied = True
                break
            if cache_complete:
                if request.max_wait_ms <= 0 or self._clock() >= deadline:
                    break
                remaining = max(0.0, deadline - self._clock())
                sleep_for = min(self._poll_interval_seconds, remaining)
                if sleep_for > 0:
                    self._sleeper(sleep_for)
                continue

            plans = self._resolve_plans(
                request.batches,
                results,
                per_partition_state,
                first_pass=first_pass,
            )
            first_pass = False

            if plans:
                blob_cache, fetch_stats = self._fetch_blobs(plans)
                added_bytes = self._assemble_records(
                    request,
                    plans,
                    blob_cache,
                    results,
                    per_partition_state,
                    total_bytes,
                )
                total_bytes += added_bytes
                if self._metrics is not None and fetch_stats is not None:
                    self._metrics.observe_consume_blob_fetches(**fetch_stats)
            else:
                blob_cache = {}

            if total_bytes >= request.min_bytes:
                long_poll_satisfied = True
                break
            if request.max_wait_ms <= 0:
                break
            if self._clock() >= deadline:
                break
            tail_waiters = [
                state for state, result in zip(per_partition_state, results)
                if (not state["done"]) and result.tail_waiter
            ]
            if not tail_waiters:
                break
            remaining = max(0.0, deadline - self._clock())
            if remaining <= 0:
                break
            sleep_for = min(self._poll_interval_seconds, remaining)
            if sleep_for > 0:
                self._sleeper(sleep_for)

        if self._metrics is not None and request.max_wait_ms > 0:
            if long_poll_satisfied:
                self._metrics.observe_consume_long_poll_hit()
            else:
                self._metrics.observe_consume_long_poll_timeout()

        return self._finalize(results, per_partition_state)

    def _consume_from_tail_cache(
        self,
        request: ConsumeRequest,
        results: list[ConsumeResultItem],
        states: list[dict[str, Any]],
        total_bytes_so_far: int,
    ) -> tuple[int, bool]:
        if self._tail_cache is None:
            return 0, False

        added_total = 0
        cache_complete = True
        request_remaining = request.max_bytes - total_bytes_so_far
        if request_remaining <= 0:
            return 0, True

        for index, batch in enumerate(request.batches):
            result = results[index]
            state = states[index]
            if state["done"] or not result.ok:
                continue

            partition_remaining = state["partition_max_bytes"] - state["bytes_used"]
            if partition_remaining <= 0:
                state["done"] = True
                result.tail_waiter = False
                continue
            remaining = min(partition_remaining, request_remaining - added_total)
            if remaining <= 0:
                break

            cached = self._tail_cache.read_records(
                batch.topic,
                batch.partition,
                state["fetch_offset"],
                remaining,
            )
            if cached is None:
                cache_complete = False
                continue

            result.high_watermark = max(result.high_watermark or 0, cached.high_watermark)
            for record in cached.records:
                if result.start_offset is None:
                    result.start_offset = record.offset
                result.records.append({"offset": record.offset, **_encode_record(record.payload)})
                result.record_count += 1
                result.end_offset = record.offset
            result.next_fetch_offset = cached.next_fetch_offset
            state["fetch_offset"] = cached.next_fetch_offset
            state["bytes_used"] += cached.payload_bytes
            added_total += cached.payload_bytes

            if state["bytes_used"] >= state["partition_max_bytes"]:
                state["done"] = True
                result.tail_waiter = False
            elif cached.next_fetch_offset > cached.high_watermark:
                result.tail_waiter = True
            else:
                result.tail_waiter = False

        return added_total, cache_complete

    def _resolve_plans(
        self,
        batches: tuple[ConsumeBatch, ...],
        results: list[ConsumeResultItem],
        states: list[dict[str, Any]],
        *,
        first_pass: bool,
    ) -> list[_PartitionPlan]:
        targets: list[int] = []
        for index, state in enumerate(states):
            if state["done"]:
                continue
            if not first_pass and not results[index].tail_waiter:
                continue
            targets.append(index)

        if not targets:
            return []

        futures: list[Future] = []
        for index in targets:
            futures.append(
                self._executor.submit(
                    self._resolve_one,
                    index,
                    batches[index],
                    states[index]["fetch_offset"],
                    states[index]["partition_max_bytes"],
                )
            )
        plans: list[_PartitionPlan] = []
        for index, future in zip(targets, futures):
            outcome = future.result()
            if isinstance(outcome, Exception):
                self._record_partition_exception(
                    results[index],
                    states[index],
                    outcome,
                )
                continue
            plan = outcome
            results[index].high_watermark = plan.high_watermark
            results[index].tail_waiter = False
            if not plan.entries:
                results[index].next_fetch_offset = states[index]["fetch_offset"]
                if states[index]["fetch_offset"] >= plan.snapshot_stop_before:
                    results[index].tail_waiter = True
                continue
            plans.append(plan)
        return plans

    def _resolve_one(
        self,
        index: int,
        batch: ConsumeBatch,
        fetch_offset: int,
        partition_max_bytes: int,
    ) -> _PartitionPlan | Exception:
        try:
            control = self._reader.get_control_record(batch.topic, batch.partition)
            high_watermark = control.sequence_counter - 1
            snapshot_stop_before = control.sequence_counter
            if fetch_offset >= snapshot_stop_before:
                return _PartitionPlan(
                    index=index,
                    topic=batch.topic,
                    partition=batch.partition,
                    fetch_offset=fetch_offset,
                    partition_max_bytes=partition_max_bytes,
                    high_watermark=high_watermark,
                    snapshot_stop_before=snapshot_stop_before,
                    entries=[],
                )

            entries: list[ResolvedEntry] = []
            estimated_bytes = 0
            next_offset = fetch_offset
            for entry in self._reader.iter_index_entries(
                batch.topic,
                batch.partition,
                fetch_offset,
                snapshot_stop_before,
            ):
                if entry.end_offset < next_offset:
                    continue
                if entry.start_offset > next_offset:
                    return InconsistentReadState(
                        f"gap before offset {entry.start_offset} in "
                        f"{batch.topic}[{batch.partition}]"
                    )
                entries.append(entry)
                overlap_end = min(entry.end_offset, snapshot_stop_before - 1)
                next_offset = overlap_end + 1
                estimated_bytes += _entry_estimated_bytes(entry)
                if estimated_bytes >= partition_max_bytes:
                    break
                if next_offset >= snapshot_stop_before:
                    break

            if next_offset < snapshot_stop_before:
                pending = LeaderlessLogReader.get_pending_cover(control, next_offset)
                if pending is not None:
                    entries.append(pending)

            return _PartitionPlan(
                index=index,
                topic=batch.topic,
                partition=batch.partition,
                fetch_offset=fetch_offset,
                partition_max_bytes=partition_max_bytes,
                high_watermark=high_watermark,
                snapshot_stop_before=snapshot_stop_before,
                entries=entries,
            )
        except Exception as exc:
            return exc

    def _fetch_blobs(
        self,
        plans: list[_PartitionPlan],
    ) -> tuple[dict[str, bytes], dict[str, int] | None]:
        # Group entries by data_key for shared-WAL fan-in.
        groups: dict[str, list[ResolvedEntry]] = {}
        for plan in plans:
            for entry in plan.entries:
                groups.setdefault(entry.data_key, []).append(entry)

        full_object_keys: list[str] = []
        range_specs: list[tuple[str, ResolvedEntry]] = []
        for data_key, entries in groups.items():
            has_byte_bounds = all(
                entry.byte_offset is not None and entry.byte_length is not None
                for entry in entries
            )
            if not has_byte_bounds:
                full_object_keys.append(data_key)
                continue
            if len(entries) >= 2:
                full_object_keys.append(data_key)
                continue
            range_specs.append((data_key, entries[0]))

        blob_cache: dict[str, bytes] = {}
        cache_hits = 0
        cache_misses = 0

        full_futures: dict[str, Future] = {}
        range_futures: list[tuple[str, ResolvedEntry, Future]] = []
        for data_key in full_object_keys:
            full_futures[data_key] = self._executor.submit(
                self._reader.read_blob_full, data_key
            )
        for data_key, entry in range_specs:
            range_futures.append(
                (
                    data_key,
                    entry,
                    self._executor.submit(self._reader.read_blob, entry),
                )
            )

        for data_key, future in full_futures.items():
            try:
                blob_cache[data_key] = future.result()
            except Exception as exc:
                blob_cache[data_key] = _BlobError(exc)  # type: ignore[assignment]
            count = len(groups[data_key])
            if count >= 2:
                cache_hits += count - 1
                cache_misses += 1
            else:
                cache_misses += 1

        for data_key, entry, future in range_futures:
            try:
                blob_cache[data_key] = future.result()
            except Exception as exc:
                blob_cache[data_key] = _BlobError(exc)  # type: ignore[assignment]
            cache_misses += 1

        stats = {
            "blob_cache_hits": cache_hits,
            "blob_cache_misses": cache_misses,
            "full_object_gets": len(full_object_keys),
            "range_gets": len(range_specs),
            "request_peak_bytes": sum(
                len(value)
                for value in blob_cache.values()
                if isinstance(value, (bytes, bytearray))
            ),
        }
        return blob_cache, stats

    def _assemble_records(
        self,
        request: ConsumeRequest,
        plans: list[_PartitionPlan],
        blob_cache: dict[str, bytes],
        results: list[ConsumeResultItem],
        states: list[dict[str, Any]],
        total_bytes_so_far: int,
    ) -> int:
        added_total = 0
        request_remaining = request.max_bytes - total_bytes_so_far

        for plan in plans:
            result = results[plan.index]
            state = states[plan.index]
            partition_remaining = state["partition_max_bytes"] - state["bytes_used"]
            partition_added = 0
            next_offset = state["fetch_offset"]
            for entry in plan.entries:
                blob = blob_cache.get(entry.data_key)
                if isinstance(blob, _BlobError):
                    self._record_partition_exception(result, state, blob.exc)
                    break
                if blob is None:
                    self._record_partition_exception(
                        result,
                        state,
                        InconsistentReadState(
                            f"missing blob for {plan.topic}[{plan.partition}]"
                        ),
                    )
                    break
                start_offset = max(next_offset, entry.start_offset)
                end_offset = min(entry.end_offset, plan.snapshot_stop_before - 1)
                if start_offset > end_offset:
                    continue
                stop = False
                for offset in range(start_offset, end_offset + 1):
                    try:
                        payload = self._reader.decode_record(entry, offset, blob)
                    except Exception as exc:
                        self._record_partition_exception(result, state, exc)
                        stop = True
                        break
                    record_size = len(payload)
                    have_record = result.record_count > 0
                    response_has_record = (total_bytes_so_far + added_total + partition_added) > 0
                    if have_record and partition_added + record_size > partition_remaining:
                        stop = True
                        break
                    if (
                        response_has_record
                        and added_total + partition_added + record_size > request_remaining
                    ):
                        stop = True
                        break
                    encoded = {"offset": offset, **_encode_record(payload)}
                    if result.start_offset is None:
                        result.start_offset = offset
                    result.records.append(encoded)
                    result.record_count += 1
                    result.end_offset = offset
                    result.next_fetch_offset = offset + 1
                    next_offset = offset + 1
                    partition_added += record_size
                    state["bytes_used"] += record_size
                if stop:
                    break
                if next_offset >= plan.snapshot_stop_before:
                    break
                if not result.ok:
                    break

            if not result.ok:
                added_total += partition_added
                continue
            state["fetch_offset"] = next_offset
            if result.next_fetch_offset is None:
                result.next_fetch_offset = next_offset
            added_total += partition_added

            if state["bytes_used"] >= state["partition_max_bytes"]:
                state["done"] = True
                result.tail_waiter = False
            elif next_offset >= plan.snapshot_stop_before:
                if partition_added == 0 and state["fetch_offset"] >= plan.snapshot_stop_before:
                    result.tail_waiter = True
                else:
                    result.tail_waiter = False
            else:
                result.tail_waiter = False
        return added_total

    def _record_partition_exception(
        self,
        result: ConsumeResultItem,
        state: dict[str, Any],
        exc: BaseException,
    ) -> None:
        result.ok = False
        result.records = []
        result.record_count = 0
        result.start_offset = None
        result.end_offset = None
        result.next_fetch_offset = None
        result.tail_waiter = False
        state["done"] = True
        if isinstance(exc, _KNOWN_READER_ERRORS):
            result.error_type = type(exc).__name__
            result.error = str(exc)
            if isinstance(exc, OffsetOutOfRange) and result.high_watermark is None:
                # We don't have a hwm to report; leave as None.
                pass
        else:
            result.error_type = "InternalError"
            result.error = type(exc).__name__ + ": " + str(exc)

    def _finalize(
        self,
        results: list[ConsumeResultItem],
        states: list[dict[str, Any]],
    ) -> dict[str, Any]:
        success_count = 0
        error_count = 0
        for result, state in zip(results, states):
            if result.ok:
                if result.next_fetch_offset is None:
                    result.next_fetch_offset = state["fetch_offset"]
                success_count += 1
            else:
                error_count += 1
        return {
            "results": [result.to_dict() for result in results],
            "success_count": success_count,
            "error_count": error_count,
        }


@dataclass
class _BlobError:
    exc: BaseException


def _entry_estimated_bytes(entry: ResolvedEntry) -> int:
    if entry.byte_length is not None:
        return entry.byte_length
    # Fallback when byte bounds are unknown: assume 1 KiB per record.
    return 1024 * entry.msg_count


def _int_env(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    parsed = int(raw)
    if parsed <= 0:
        raise ValueError(f"{name} must be > 0")
    return parsed


__all__ = [
    "BrokerConsumeService",
    "ConsumeBackpressureRejected",
    "ConsumeBatch",
    "ConsumeRequest",
    "ConsumeRequestValidationError",
    "ConsumeResultItem",
    "DEFAULT_CONSUMER_DEFAULT_MAX_BYTES",
    "DEFAULT_CONSUMER_DEFAULT_PARTITION_MAX_BYTES",
    "DEFAULT_CONSUMER_INFLIGHT_MULTIPLIER",
    "DEFAULT_CONSUMER_MAX_WAIT_MS_CAP",
    "DEFAULT_CONSUMER_POLL_INTERVAL_MS",
    "DEFAULT_CONSUMER_READ_WORKERS",
    "parse_consume_request",
]
