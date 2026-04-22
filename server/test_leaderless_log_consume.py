from __future__ import annotations

import sys
import threading
import time
import unittest
from dataclasses import dataclass, field
from pathlib import Path

SERVER = Path(__file__).resolve().parent
ROOT = SERVER.parent

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.leaderless_log_common import (
    BATCH_ENCODING,
    ControlRecord,
    EntryType,
    LogState,
    PendingAppend,
    encode_batch_payloads,
)
from server.leaderless_log_consume import (
    BrokerConsumeService,
    ConsumeBackpressureRejected,
    ConsumeBatch,
    ConsumeRequest,
    ConsumeRequestValidationError,
    parse_consume_request,
)
from server.leaderless_log_metrics import LeaderlessLogMetrics
from server.leaderless_log_reader import (
    BlobNotFound,
    InconsistentReadState,
    OffsetOutOfRange,
    PartitionNotInitialized,
    ResolvedEntry,
)
from server.leaderless_log_tail_cache import BrokerTailCache


@dataclass
class _SharedBlob:
    """A fake shared WAL blob holding multiple per-partition slices.

    Each slice is an LLW1 batch payload encoded by encode_batch_payloads.
    """

    data_key: str
    body: bytes
    slices: dict[tuple[str, int], tuple[int, int]]  # (topic, partition) -> (offset, length)


class FakeReader:
    def __init__(self) -> None:
        self._controls: dict[tuple[str, int], ControlRecord] = {}
        self._entries: dict[tuple[str, int], list[ResolvedEntry]] = {}
        self._blobs: dict[str, bytes] = {}
        self._fail_blob: dict[str, Exception] = {}
        self.full_object_get_calls: list[str] = []
        self.range_get_calls: list[tuple[str, int, int]] = []
        self._lock = threading.Lock()

    def add_partition(
        self,
        topic: str,
        partition: int,
        records: list[bytes],
        *,
        data_key: str,
        start_offset: int = 1,
    ) -> ResolvedEntry:
        body, encoding = encode_batch_payloads(records)
        end_offset = start_offset + len(records) - 1
        entry = ResolvedEntry(
            start_offset=start_offset,
            end_offset=end_offset,
            msg_count=len(records),
            entry_type=EntryType.WAL,
            data_key=data_key,
            encoding=encoding,
            created_at_ms=1,
            source="index",
            byte_offset=0,
            byte_length=len(body),
        )
        self._blobs[data_key] = body
        self._entries.setdefault((topic, partition), []).append(entry)
        self._controls[(topic, partition)] = ControlRecord(
            log_state=LogState.OPEN,
            sequence_counter=end_offset + 1,
            pending=None,
        )
        return entry

    def add_shared_blob(
        self,
        data_key: str,
        partitions: list[tuple[str, int, list[bytes]]],
        *,
        start_offsets: dict[tuple[str, int], int] | None = None,
    ) -> None:
        body = bytearray()
        slices: dict[tuple[str, int], tuple[int, int]] = {}
        for topic, partition, records in partitions:
            payload, _ = encode_batch_payloads(records)
            offset = len(body)
            body.extend(payload)
            slices[(topic, partition)] = (offset, len(payload))
        self._blobs[data_key] = bytes(body)
        for topic, partition, records in partitions:
            byte_offset, byte_length = slices[(topic, partition)]
            start_offset = (
                start_offsets.get((topic, partition), 1)
                if start_offsets is not None
                else 1
            )
            end_offset = start_offset + len(records) - 1
            entry = ResolvedEntry(
                start_offset=start_offset,
                end_offset=end_offset,
                msg_count=len(records),
                entry_type=EntryType.WAL,
                data_key=data_key,
                encoding=BATCH_ENCODING,
                created_at_ms=1,
                source="index",
                byte_offset=byte_offset,
                byte_length=byte_length,
            )
            self._entries.setdefault((topic, partition), []).append(entry)
            self._controls[(topic, partition)] = ControlRecord(
                log_state=LogState.OPEN,
                sequence_counter=end_offset + 1,
                pending=None,
            )

    def set_high_watermark(self, topic: str, partition: int, sequence_counter: int) -> None:
        self._controls[(topic, partition)] = ControlRecord(
            log_state=LogState.OPEN,
            sequence_counter=sequence_counter,
            pending=None,
        )

    def fail_blob(self, data_key: str, exc: Exception) -> None:
        self._fail_blob[data_key] = exc

    def get_control_record(self, topic: str, partition: int) -> ControlRecord:
        key = (topic, partition)
        if key not in self._controls:
            raise PartitionNotInitialized(f"{topic}[{partition}] not initialized")
        return self._controls[key]

    def iter_index_entries(
        self,
        topic: str,
        partition: int,
        start_offset: int,
        stop_before: int,
    ):
        for entry in self._entries.get((topic, partition), []):
            if entry.start_offset >= stop_before:
                break
            if entry.end_offset < start_offset:
                continue
            yield entry

    def read_blob(self, entry: ResolvedEntry) -> bytes:
        with self._lock:
            self.range_get_calls.append(
                (entry.data_key, entry.byte_offset or 0, entry.byte_length or 0)
            )
        if entry.data_key in self._fail_blob:
            raise self._fail_blob[entry.data_key]
        blob = self._blobs[entry.data_key]
        if entry.byte_offset is not None and entry.byte_length is not None:
            return blob[entry.byte_offset : entry.byte_offset + entry.byte_length]
        return blob

    def read_blob_full(self, data_key: str) -> bytes:
        with self._lock:
            self.full_object_get_calls.append(data_key)
        if data_key in self._fail_blob:
            raise self._fail_blob[data_key]
        return self._blobs[data_key]

    def decode_record(self, entry: ResolvedEntry, offset: int, blob: bytes) -> bytes:
        # Reuse the reader's decode logic by calling the same helper.
        from server.leaderless_log_reader import LeaderlessLogReader

        reader_obj = object.__new__(LeaderlessLogReader)
        reader_obj._compacted_reader = None  # type: ignore[attr-defined]
        # Slice into the per-partition body if this entry has byte bounds and
        # the caller passed the *whole* shared blob (full-object cache).
        if (
            entry.byte_offset is not None
            and entry.byte_length is not None
            and len(blob) > entry.byte_length
        ):
            blob = blob[entry.byte_offset : entry.byte_offset + entry.byte_length]
        return reader_obj._decode_entry_message(entry, offset, blob)


class _FakeClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def _make_service(reader: FakeReader, **kwargs) -> BrokerConsumeService:
    clock = kwargs.pop("clock", None)
    sleeper = kwargs.pop("sleeper", None)
    return BrokerConsumeService(
        reader,
        max_workers=2,
        clock=clock if clock is not None else time.monotonic,
        sleeper=sleeper if sleeper is not None else time.sleep,
        **kwargs,
    )


class ParseConsumeRequestTest(unittest.TestCase):
    def test_parses_minimal_request(self) -> None:
        req = parse_consume_request(
            {
                "topic_partitions": [
                    {"topic": "orders", "partition": 0, "fetch_offset": 1}
                ]
            }
        )
        self.assertEqual(1, len(req.batches))
        self.assertEqual("orders", req.batches[0].topic)
        self.assertEqual(1, req.batches[0].fetch_offset)
        self.assertEqual(0, req.max_wait_ms)
        self.assertEqual(1, req.min_bytes)

    def test_rejects_empty_batch_list(self) -> None:
        with self.assertRaises(ConsumeRequestValidationError):
            parse_consume_request({"topic_partitions": []})

    def test_rejects_zero_fetch_offset(self) -> None:
        with self.assertRaises(ConsumeRequestValidationError):
            parse_consume_request(
                {
                    "topic_partitions": [
                        {"topic": "orders", "partition": 0, "fetch_offset": 0}
                    ]
                }
            )

    def test_rejects_negative_partition(self) -> None:
        with self.assertRaises(ConsumeRequestValidationError):
            parse_consume_request(
                {
                    "topic_partitions": [
                        {"topic": "orders", "partition": -1, "fetch_offset": 1}
                    ]
                }
            )

    def test_rejects_boolean_partition(self) -> None:
        with self.assertRaises(ConsumeRequestValidationError):
            parse_consume_request(
                {
                    "topic_partitions": [
                        {"topic": "orders", "partition": True, "fetch_offset": 1}
                    ]
                }
            )

    def test_rejects_zero_max_bytes(self) -> None:
        with self.assertRaises(ConsumeRequestValidationError):
            parse_consume_request(
                {
                    "topic_partitions": [
                        {"topic": "orders", "partition": 0, "fetch_offset": 1}
                    ],
                    "max_bytes": 0,
                }
            )

    def test_clamps_max_wait_ms(self) -> None:
        req = parse_consume_request(
            {
                "topic_partitions": [
                    {"topic": "orders", "partition": 0, "fetch_offset": 1}
                ],
                "max_wait_ms": 1_000_000,
            },
            max_wait_ms_cap=5000,
        )
        self.assertEqual(5000, req.max_wait_ms)

    def test_rejects_non_object_top_level(self) -> None:
        with self.assertRaises(ConsumeRequestValidationError):
            parse_consume_request([1, 2, 3])


class BrokerConsumeServiceHappyPathTest(unittest.TestCase):
    def test_single_partition_returns_records(self) -> None:
        reader = FakeReader()
        reader.add_partition(
            "orders",
            0,
            [b"alpha", b"beta", b"gamma"],
            data_key="s3://bucket/wal-1",
        )
        service = _make_service(reader)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=0,
                    min_bytes=10_000,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        self.assertEqual(1, response["success_count"])
        self.assertEqual(0, response["error_count"])
        result = response["results"][0]
        self.assertTrue(result["ok"])
        self.assertEqual(3, result["record_count"])
        self.assertEqual(3, result["high_watermark"])
        self.assertEqual(1, result["start_offset"])
        self.assertEqual(3, result["end_offset"])
        self.assertEqual(4, result["next_fetch_offset"])
        payloads = [r.get("payload") for r in result["records"]]
        self.assertEqual(["alpha", "beta", "gamma"], payloads)

    def test_records_with_non_utf8_payload_are_base64(self) -> None:
        reader = FakeReader()
        reader.add_partition(
            "orders",
            0,
            [b"\x80\x81"],
            data_key="s3://bucket/wal-binary",
        )
        service = _make_service(reader)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=0,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        records = response["results"][0]["records"]
        self.assertIn("base64", records[0])

    def test_partition_at_high_watermark_returns_empty_ok(self) -> None:
        reader = FakeReader()
        reader.add_partition(
            "orders",
            0,
            [b"alpha"],
            data_key="s3://bucket/wal-1",
        )
        service = _make_service(reader)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=2,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=0,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        self.assertEqual(1, response["success_count"])
        result = response["results"][0]
        self.assertTrue(result["ok"])
        self.assertEqual(0, result["record_count"])
        self.assertEqual(2, result["next_fetch_offset"])

    def test_mixed_success_and_errors(self) -> None:
        reader = FakeReader()
        reader.add_partition(
            "orders",
            0,
            [b"a", b"b"],
            data_key="s3://bucket/wal-orders",
        )
        # Partition payments[1] has no entries — PartitionNotInitialized.
        service = _make_service(reader)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                        ConsumeBatch(
                            topic="payments",
                            partition=1,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=0,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        self.assertEqual(1, response["success_count"])
        self.assertEqual(1, response["error_count"])
        results = response["results"]
        self.assertTrue(results[0]["ok"])
        self.assertFalse(results[1]["ok"])
        self.assertEqual("PartitionNotInitialized", results[1]["error_type"])


class BrokerConsumeServiceTailCacheTest(unittest.TestCase):
    def test_tail_cache_hit_returns_records_without_reader_io(self) -> None:
        reader = FakeReader()
        tail_cache = BrokerTailCache(max_bytes=10_000)
        tail_cache.append_records("orders", 0, 1, [b"alpha", b"beta"])
        service = _make_service(reader, tail_cache=tail_cache)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=0,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        result = response["results"][0]
        self.assertTrue(result["ok"])
        self.assertEqual(2, result["record_count"])
        self.assertEqual(2, result["high_watermark"])
        self.assertEqual(3, result["next_fetch_offset"])
        self.assertEqual(["alpha", "beta"], [
            record["payload"] for record in result["records"]
        ])
        self.assertEqual([], reader.full_object_get_calls)
        self.assertEqual([], reader.range_get_calls)

    def test_tail_cache_empty_tail_does_not_fall_back_to_reader(self) -> None:
        reader = FakeReader()
        tail_cache = BrokerTailCache(max_bytes=10_000)
        tail_cache.append_records("orders", 0, 1, [b"alpha", b"beta"])
        service = _make_service(reader, tail_cache=tail_cache)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=3,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=0,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        result = response["results"][0]
        self.assertTrue(result["ok"])
        self.assertEqual(0, result["record_count"])
        self.assertEqual(2, result["high_watermark"])
        self.assertEqual(3, result["next_fetch_offset"])
        self.assertEqual([], reader.full_object_get_calls)
        self.assertEqual([], reader.range_get_calls)


class BrokerConsumeServiceFanInTest(unittest.TestCase):
    def test_two_partitions_in_same_blob_use_one_full_get(self) -> None:
        reader = FakeReader()
        reader.add_shared_blob(
            "s3://bucket/shared-1",
            [
                ("orders", 0, [b"alpha", b"beta"]),
                ("orders", 1, [b"gamma"]),
            ],
        )
        service = _make_service(reader)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                        ConsumeBatch(
                            topic="orders",
                            partition=1,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=0,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        self.assertEqual(2, response["success_count"])
        self.assertEqual(["s3://bucket/shared-1"], reader.full_object_get_calls)
        self.assertEqual([], reader.range_get_calls)
        records_p0 = [r["payload"] for r in response["results"][0]["records"]]
        records_p1 = [r["payload"] for r in response["results"][1]["records"]]
        self.assertEqual(["alpha", "beta"], records_p0)
        self.assertEqual(["gamma"], records_p1)

    def test_three_distinct_blobs_use_three_range_gets(self) -> None:
        reader = FakeReader()
        reader.add_partition("a", 0, [b"x"], data_key="s3://bucket/blob-a")
        reader.add_partition("b", 0, [b"y"], data_key="s3://bucket/blob-b")
        reader.add_partition("c", 0, [b"z"], data_key="s3://bucket/blob-c")
        service = _make_service(reader)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=tuple(
                        ConsumeBatch(
                            topic=t,
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        )
                        for t in ("a", "b", "c")
                    ),
                    max_wait_ms=0,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        self.assertEqual(3, response["success_count"])
        self.assertEqual([], reader.full_object_get_calls)
        self.assertEqual(3, len(reader.range_get_calls))

    def test_blob_not_found_isolates_to_one_partition(self) -> None:
        reader = FakeReader()
        reader.add_partition("a", 0, [b"x"], data_key="s3://bucket/blob-a")
        reader.add_partition("b", 0, [b"y"], data_key="s3://bucket/blob-b")
        reader.fail_blob("s3://bucket/blob-b", BlobNotFound("missing"))
        service = _make_service(reader)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="a",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                        ConsumeBatch(
                            topic="b",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=0,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        self.assertEqual(1, response["success_count"])
        self.assertEqual(1, response["error_count"])
        self.assertEqual("BlobNotFound", response["results"][1]["error_type"])


class BrokerConsumeServiceByteCapTest(unittest.TestCase):
    def test_partition_max_bytes_truncates(self) -> None:
        reader = FakeReader()
        reader.add_partition(
            "orders",
            0,
            [b"a" * 10, b"b" * 10, b"c" * 10],
            data_key="s3://bucket/wal-1",
        )
        service = _make_service(reader)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=15,
                        ),
                    ),
                    max_wait_ms=0,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        result = response["results"][0]
        # First record returned, second record would push over 15 bytes => stop.
        self.assertEqual(1, result["record_count"])
        self.assertEqual(2, result["next_fetch_offset"])

    def test_oversized_first_record_is_still_returned(self) -> None:
        reader = FakeReader()
        reader.add_partition(
            "orders",
            0,
            [b"x" * 100],
            data_key="s3://bucket/wal-big",
        )
        service = _make_service(reader)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=5,
                        ),
                    ),
                    max_wait_ms=0,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        result = response["results"][0]
        self.assertEqual(1, result["record_count"])

    def test_request_max_bytes_truncates_across_partitions(self) -> None:
        reader = FakeReader()
        reader.add_partition("a", 0, [b"x" * 50], data_key="s3://bucket/blob-a")
        reader.add_partition("b", 0, [b"y" * 50], data_key="s3://bucket/blob-b")
        service = _make_service(reader)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="a",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                        ConsumeBatch(
                            topic="b",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=0,
                    min_bytes=1,
                    max_bytes=60,
                )
            )
        finally:
            service.close()

        # First partition exhausts request budget.
        records_a = response["results"][0]["records"]
        records_b = response["results"][1]["records"]
        self.assertEqual(1, len(records_a))
        self.assertEqual(0, len(records_b))


class BrokerConsumeServiceLongPollTest(unittest.TestCase):
    def test_long_poll_returns_when_data_appears(self) -> None:
        reader = FakeReader()
        reader.set_high_watermark("orders", 0, sequence_counter=1)  # empty
        clock = _FakeClock()
        appended = {"done": False}

        def sleeper(seconds: float) -> None:
            clock.sleeps.append(seconds)
            clock.now += seconds
            if not appended["done"]:
                reader.add_partition(
                    "orders",
                    0,
                    [b"alpha"],
                    data_key="s3://bucket/wal-late",
                )
                appended["done"] = True

        service = _make_service(reader, clock=clock.time, sleeper=sleeper)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=500,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        result = response["results"][0]
        self.assertTrue(result["ok"])
        self.assertEqual(1, result["record_count"])
        self.assertEqual("alpha", result["records"][0]["payload"])

    def test_long_poll_times_out_with_empty_records(self) -> None:
        reader = FakeReader()
        reader.set_high_watermark("orders", 0, sequence_counter=1)
        clock = _FakeClock()

        def sleeper(seconds: float) -> None:
            clock.sleeps.append(seconds)
            clock.now += seconds

        service = _make_service(reader, clock=clock.time, sleeper=sleeper)
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=200,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        result = response["results"][0]
        self.assertTrue(result["ok"])
        self.assertEqual(0, result["record_count"])
        self.assertEqual(1, result["next_fetch_offset"])

    def test_tail_cache_only_timeout_counts_as_long_poll_timeout(self) -> None:
        reader = FakeReader()
        tail_cache = BrokerTailCache(max_bytes=10_000)
        tail_cache.append_records("orders", 0, 1, [b"alpha", b"beta"])
        metrics = LeaderlessLogMetrics()
        clock = _FakeClock()

        def sleeper(seconds: float) -> None:
            clock.sleeps.append(seconds)
            clock.now += seconds

        service = _make_service(
            reader,
            tail_cache=tail_cache,
            metrics=metrics,
            clock=clock.time,
            sleeper=sleeper,
        )
        try:
            response = service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=3,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=200,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        result = response["results"][0]
        self.assertTrue(result["ok"])
        self.assertEqual(0, result["record_count"])
        self.assertEqual(3, result["next_fetch_offset"])
        snapshot = metrics.snapshot()
        self.assertEqual(0, snapshot["http"]["consume_long_poll_hits_total"])
        self.assertEqual(1, snapshot["http"]["consume_long_poll_timeouts_total"])


class BrokerConsumeServiceBackpressureTest(unittest.TestCase):
    def test_full_inflight_semaphore_raises(self) -> None:
        reader = FakeReader()
        reader.add_partition("a", 0, [b"x"], data_key="s3://bucket/blob-a")
        service = BrokerConsumeService(
            reader,
            max_workers=1,
            inflight_multiplier=1,
        )
        try:
            # Hand-acquire the inflight semaphore to simulate saturation.
            self.assertTrue(service._inflight_semaphore.acquire(blocking=False))
            with self.assertRaises(ConsumeBackpressureRejected):
                service.consume(
                    ConsumeRequest(
                        batches=(
                            ConsumeBatch(
                                topic="a",
                                partition=0,
                                fetch_offset=1,
                                partition_max_bytes=100,
                            ),
                        ),
                        max_wait_ms=0,
                        min_bytes=1,
                        max_bytes=1000,
                    )
                )
        finally:
            service._inflight_semaphore.release()
            service.close()


class BrokerConsumeServiceMetricsTest(unittest.TestCase):
    def test_metrics_observe_records_and_bytes(self) -> None:
        reader = FakeReader()
        reader.add_partition(
            "orders", 0, [b"alpha", b"beta"], data_key="s3://bucket/wal-1"
        )
        metrics = LeaderlessLogMetrics()
        service = BrokerConsumeService(reader, metrics=metrics, max_workers=2)
        try:
            service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=0,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        snapshot = metrics.snapshot()
        http = snapshot["http"]
        self.assertEqual(1, http["consume_requests_total"])
        self.assertEqual(2, http["consume_records_returned_total"])
        self.assertEqual(9, http["consume_bytes_returned_total"])
        self.assertEqual(1, http["consume_partition_results_total"]["ok"])

    def test_metrics_record_blob_cache_hits_for_fan_in(self) -> None:
        reader = FakeReader()
        reader.add_shared_blob(
            "s3://bucket/shared-1",
            [
                ("orders", 0, [b"alpha"]),
                ("orders", 1, [b"beta"]),
            ],
        )
        metrics = LeaderlessLogMetrics()
        service = BrokerConsumeService(reader, metrics=metrics, max_workers=2)
        try:
            service.consume(
                ConsumeRequest(
                    batches=(
                        ConsumeBatch(
                            topic="orders",
                            partition=0,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                        ConsumeBatch(
                            topic="orders",
                            partition=1,
                            fetch_offset=1,
                            partition_max_bytes=10_000,
                        ),
                    ),
                    max_wait_ms=0,
                    min_bytes=1,
                    max_bytes=10_000,
                )
            )
        finally:
            service.close()

        snapshot = metrics.snapshot()
        http = snapshot["http"]
        self.assertEqual(1, http["consume_blob_cache_hits_total"])
        self.assertEqual(1, http["consume_blob_cache_full_object_gets_total"])
        self.assertEqual(0, http["consume_blob_cache_range_gets_total"])
        self.assertEqual(
            1,
            http["consume_blob_cache_request_peak_bytes"]["buckets"]["1024.0"],
        )


if __name__ == "__main__":
    unittest.main()
