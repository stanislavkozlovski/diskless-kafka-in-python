from __future__ import annotations

import http.client
import json
import socket
import sys
import tempfile
import threading
import time
import types
import unittest
from dataclasses import dataclass
from pathlib import Path

SERVER = Path(__file__).resolve().parent
ROOT = SERVER.parent

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.leaderless_log_broker import (
    BrokerHTTPServer,
    BrokerProduceService,
    ProduceBatch,
    RequestValidationError,
    _response_status,
    parse_produce_request,
)
from server.leaderless_log_consume import ConsumeBackpressureRejected, ConsumeRequest
from server.leaderless_log_metrics import LeaderlessLogMetrics
from server.leaderless_log_tail_cache import BrokerTailCache
from server.leaderless_log_writer import (
    AppendResult,
    BackPressureRejected,
    BatchingProducer,
    LeaderlessLogWriter,
    SharedAppendGroup,
)
from concurrent.futures import ThreadPoolExecutor


def _snapshot(metrics: LeaderlessLogMetrics) -> dict[str, object]:
    return json.loads(metrics.render_latest().decode("utf-8"))


class _NoOpRefresher:
    def schedule_refresh_if_stale(self) -> bool:
        return False


@dataclass(frozen=True)
class FakeAppendResult:
    topic: str
    partition: int
    start_offset: int
    end_offset: int
    count: int
    index_key: str
    wal_uri: str


class FakeSharedWriter:
    def __init__(self) -> None:
        self.initialized: list[tuple[str, int]] = []
        self.shared_appends: list[list[tuple[str, int, list[bytes]]]] = []
        self._next_offsets: dict[tuple[str, int], int] = {}
        self._failures: dict[tuple[str, int], Exception] = {}
        self._initialize_failures: dict[tuple[str, int], list[Exception]] = {}
        self._append_trace_payload: dict[str, object] | None = None
        self.closed = False
        self._lock = threading.Lock()

    def fail_partition(self, topic: str, partition: int, exc: Exception) -> None:
        self._failures[(topic, partition)] = exc

    def fail_initialize_partition(self, topic: str, partition: int, exc: Exception) -> None:
        self._initialize_failures.setdefault((topic, partition), []).append(exc)

    def initialize_partition(self, topic: str, partition: int) -> None:
        with self._lock:
            failures = self._initialize_failures.get((topic, partition))
            if failures:
                failure = failures.pop(0)
                if not failures:
                    del self._initialize_failures[(topic, partition)]
                raise failure
            self.initialized.append((topic, partition))

    def append_shared(
        self,
        groups: list[SharedAppendGroup],
    ) -> list[FakeAppendResult | Exception]:
        snapshot = [
            (group.topic, group.partition, list(group.payloads))
            for group in groups
        ]
        with self._lock:
            self.shared_appends.append(snapshot)
            wal_uri = f"s3://bucket/shared/{len(self.shared_appends)}"
            self._append_trace_payload = {
                "blob_bytes": sum(
                    len(payload) for group in groups for payload in group.payloads
                ),
                "group_count": len(groups),
                "groups": [
                    {
                        "topic": group.topic,
                        "partition": group.partition,
                        "record_count": len(group.payloads),
                        "payload_bytes": sum(len(payload) for payload in group.payloads),
                    }
                    for group in groups
                ],
                "metadata_parallelism": 1,
                "payload_bytes": sum(
                    len(payload) for group in groups for payload in group.payloads
                ),
                "record_count": sum(len(group.payloads) for group in groups),
                "result": "success",
                "wal_put": {
                    "duration_seconds": 0.004,
                    "key": "llog/wal-shared/blob",
                    "result": "success",
                    "size_bytes": sum(
                        len(payload) for group in groups for payload in group.payloads
                    ),
                    "system_after": None,
                    "system_before": None,
                },
                "stage_counts": {
                    "clear_pending": len(groups),
                    "encode_shared_blob": 1,
                    "metadata_loop": 1,
                    "put_index_entry": len(groups),
                    "reserve_offsets": len(groups),
                    "write_shared_wal_blob": 1,
                },
                "stage_duration_seconds": {
                    "clear_pending": 0.003,
                    "encode_shared_blob": 0.001,
                    "metadata_loop": 0.006,
                    "put_index_entry": 0.002,
                    "reserve_offsets": 0.001,
                    "write_shared_wal_blob": 0.004,
                },
                "stage_result_counts": {
                    "clear_pending": {"success": len(groups)},
                    "encode_shared_blob": {"success": 1},
                    "metadata_loop": {"success": 1},
                    "put_index_entry": {"success": len(groups)},
                    "reserve_offsets": {"success": len(groups)},
                    "write_shared_wal_blob": {"success": 1},
                },
            }

        outcomes: list[FakeAppendResult | Exception] = []
        for group in groups:
            key = (group.topic, group.partition)
            failure = self._failures.get(key)
            if failure is not None:
                outcomes.append(failure)
                continue

            with self._lock:
                start_offset = self._next_offsets.get(key, 1)
                count = len(group.payloads)
                end_offset = start_offset + count - 1
                self._next_offsets[key] = end_offset + 1

            outcomes.append(
                FakeAppendResult(
                    topic=group.topic,
                    partition=group.partition,
                    start_offset=start_offset,
                    end_offset=end_offset,
                    count=count,
                    index_key=f"index/{group.topic}/{group.partition}/{end_offset}",
                    wal_uri=wal_uri,
                )
            )
        return outcomes

    def consume_last_append_trace(self) -> dict[str, object] | None:
        with self._lock:
            payload = self._append_trace_payload
            self._append_trace_payload = None
            return payload

    def close(self) -> None:
        self.closed = True


class FakeConsumeService:
    def __init__(self, response: dict[str, object] | None = None) -> None:
        self.response = response or {
            "results": [],
            "success_count": 0,
            "error_count": 0,
        }
        self.requests: list[ConsumeRequest] = []
        self.raise_exc: Exception | None = None
        self.closed = False

    def consume(self, request: ConsumeRequest) -> dict[str, object]:
        self.requests.append(request)
        if self.raise_exc is not None:
            raise self.raise_exc
        return self.response

    def close(self) -> None:
        self.closed = True


class ParseProduceRequestTest(unittest.TestCase):
    def test_accepts_utf8_and_base64_records(self) -> None:
        payload = {
            "topic_partitions": [
                {
                    "topic": "orders",
                    "partition": 0,
                    "records": ["alpha", {"base64": "AAE="}],
                }
            ]
        }

        batches = parse_produce_request(payload)

        self.assertEqual(
            batches,
            [ProduceBatch(topic="orders", partition=0, records=[b"alpha", b"\x00\x01"])],
        )

    def test_rejects_invalid_base64(self) -> None:
        payload = {
            "topic_partitions": [
                {
                    "topic": "orders",
                    "partition": 0,
                    "records": [{"base64": "not-base64"}],
                }
            ]
        }

        with self.assertRaises(RequestValidationError):
            parse_produce_request(payload)

    def test_rejects_empty_batch_list(self) -> None:
        with self.assertRaises(RequestValidationError):
            parse_produce_request({"topic_partitions": []})


class BrokerProduceServiceTest(unittest.TestCase):
    def test_returns_success_for_each_written_partition(self) -> None:
        writer = FakeSharedWriter()
        service = BrokerProduceService(writer)

        response = service.produce(
            [
                ProduceBatch(topic="orders", partition=0, records=[b"a", b"b"]),
                ProduceBatch(topic="payments", partition=1, records=[b"c"]),
            ]
        )

        self.assertEqual(response["success_count"], 2)
        self.assertEqual(response["error_count"], 0)
        self.assertEqual(writer.initialized, [("orders", 0), ("payments", 1)])
        self.assertEqual(
            writer.shared_appends,
            [[("orders", 0, [b"a", b"b"]), ("payments", 1, [b"c"])]],
        )

    def test_keeps_going_when_one_partition_fails(self) -> None:
        writer = FakeSharedWriter()
        writer.fail_partition("orders", 0, RuntimeError("partition fenced"))
        service = BrokerProduceService(writer)

        response = service.produce(
            [
                ProduceBatch(topic="orders", partition=0, records=[b"a"]),
                ProduceBatch(topic="payments", partition=1, records=[b"b"]),
            ]
        )

        self.assertEqual(response["success_count"], 1)
        self.assertEqual(response["error_count"], 1)
        self.assertEqual(response["results"][0]["ok"], False)
        self.assertEqual(response["results"][0]["error"], "partition fenced")
        self.assertEqual(response["results"][1]["ok"], True)

    def test_response_status_uses_503_for_full_backpressure(self) -> None:
        response = {
            "results": [
                {
                    "topic": "orders",
                    "partition": 0,
                    "ok": False,
                    "error_type": "BackPressureRejected",
                    "error": "buffer full",
                }
            ],
            "success_count": 0,
            "error_count": 1,
        }

        self.assertEqual(503, _response_status(response))

    def test_metrics_record_produce_outcomes(self) -> None:
        writer = FakeSharedWriter()
        writer.fail_partition("orders", 0, RuntimeError("partition fenced"))
        metrics = LeaderlessLogMetrics()
        service = BrokerProduceService(writer, metrics=metrics)

        service.produce(
            [
                ProduceBatch(topic="orders", partition=0, records=[b"a"]),
                ProduceBatch(topic="payments", partition=1, records=[b"b", b"c"]),
            ]
        )

        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["http"]["accepted_produce_requests"])
        self.assertEqual(0, snapshot["http"]["rejected_produce_requests"])
        self.assertEqual(2, snapshot["http"]["distinct_topic_partitions_seen"])
        self.assertEqual(2, snapshot["http"]["records_accepted"])
        self.assertEqual(2, snapshot["http"]["request_payload_bytes_accepted"])

    def test_successful_produce_populates_tail_cache(self) -> None:
        writer = FakeSharedWriter()
        tail_cache = BrokerTailCache(max_bytes=10_000)
        service = BrokerProduceService(writer, tail_cache=tail_cache)

        service.produce([ProduceBatch(topic="orders", partition=0, records=[b"a", b"b"])])

        cached = tail_cache.read_records("orders", 0, 1, 10_000)
        self.assertIsNotNone(cached)
        assert cached is not None
        self.assertEqual(2, cached.high_watermark)
        self.assertEqual([b"a", b"b"], [record.payload for record in cached.records])

class BatchingProducerTest(unittest.TestCase):
    def test_initialize_partition_skips_known_partition(self) -> None:
        underlying = FakeSharedWriter()
        metrics = LeaderlessLogMetrics()
        producer = BatchingProducer(underlying, metrics=metrics)

        try:
            producer.initialize_partition("orders", 0)
            producer.initialize_partition("orders", 0)
        finally:
            producer.close()

        self.assertEqual([("orders", 0)], underlying.initialized)
        snapshot = _snapshot(metrics)
        self.assertEqual(2, snapshot["batching"]["partition_initialize_attempts"])
        self.assertEqual(1, snapshot["batching"]["partition_initialize_successes"])
        self.assertEqual(1, snapshot["batching"]["partition_initialize_cache_hits"])
        self.assertEqual(1, snapshot["batching"]["partition_initialize_cache_misses"])

    def test_initialize_partition_retries_after_failure(self) -> None:
        underlying = FakeSharedWriter()
        underlying.fail_initialize_partition("orders", 0, RuntimeError("init failed"))
        metrics = LeaderlessLogMetrics()
        producer = BatchingProducer(underlying, metrics=metrics)

        try:
            with self.assertRaisesRegex(RuntimeError, "init failed"):
                producer.initialize_partition("orders", 0)
            producer.initialize_partition("orders", 0)
        finally:
            producer.close()

        self.assertEqual([("orders", 0)], underlying.initialized)
        snapshot = _snapshot(metrics)
        self.assertEqual(2, snapshot["batching"]["partition_initialize_attempts"])
        self.assertEqual(1, snapshot["batching"]["partition_initialize_successes"])
        self.assertEqual(1, snapshot["batching"]["partition_initialize_failures"])
        self.assertEqual(0, snapshot["batching"]["partition_initialize_cache_hits"])
        self.assertEqual(2, snapshot["batching"]["partition_initialize_cache_misses"])

    def test_initialize_partition_concurrent_calls_only_hit_underlying_once(self) -> None:
        underlying = FakeSharedWriter()
        producer = BatchingProducer(underlying)
        barrier = threading.Barrier(3)
        errors: list[Exception] = []

        def initialize() -> None:
            try:
                barrier.wait()
                producer.initialize_partition("orders", 0)
            except Exception as exc:  # pragma: no cover - test helper
                errors.append(exc)

        thread_one = threading.Thread(target=initialize)
        thread_two = threading.Thread(target=initialize)
        thread_one.start()
        thread_two.start()
        barrier.wait()
        thread_one.join(timeout=2)
        thread_two.join(timeout=2)
        producer.close()

        self.assertFalse(thread_one.is_alive())
        self.assertFalse(thread_two.is_alive())
        self.assertEqual([], errors)
        self.assertEqual([("orders", 0)], underlying.initialized)

    def test_initialize_partition_cached_hit_skips_underlying_lock(self) -> None:
        underlying = FakeSharedWriter()
        producer = BatchingProducer(underlying)
        errors: list[Exception] = []

        try:
            producer.initialize_partition("orders", 0)

            def initialize() -> None:
                try:
                    producer.initialize_partition("orders", 0)
                except Exception as exc:  # pragma: no cover - test helper
                    errors.append(exc)

            thread = threading.Thread(target=initialize)
            with producer._underlying_lock:  # type: ignore[attr-defined]
                thread.start()
                thread.join(timeout=0.2)
                blocked_on_underlying_lock = thread.is_alive()
            thread.join(timeout=2)
        finally:
            producer.close()

        self.assertFalse(blocked_on_underlying_lock)
        self.assertFalse(thread.is_alive())
        self.assertEqual([], errors)
        self.assertEqual([("orders", 0)], underlying.initialized)

    def test_flush_trace_file_records_batch_and_writer_details(self) -> None:
        underlying = FakeSharedWriter()
        with tempfile.TemporaryDirectory() as tmpdir:
            trace_path = Path(tmpdir) / "broker-000-batch-flush-trace.jsonl"
            producer = BatchingProducer(
                underlying,
                max_bytes=3,
                max_delay_ms=10_000,
                max_buffer_bytes=12,
                flush_trace_path=trace_path,
            )

            try:
                outcomes = producer.append_shared(
                    [SharedAppendGroup(topic="orders", partition=0, payloads=[b"a", b"b", b"c"])]
                )
            finally:
                producer.close()

            self.assertEqual(1, len(outcomes))
            trace_lines = trace_path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(1, len(trace_lines))
            trace = json.loads(trace_lines[0])
            self.assertEqual(1, trace["flush_id"])
            self.assertEqual("size", trace["trigger"])
            self.assertEqual("success", trace["result"])
            self.assertEqual(1, trace["group_count"])
            self.assertEqual(1, trace["waiter_count"])
            self.assertEqual(3, trace["record_count"])
            self.assertEqual(3, trace["payload_bytes"])
            self.assertEqual(1, trace["queue_wait_seconds"]["count"])
            self.assertEqual(1, trace["outcomes"]["success_count"])
            self.assertEqual(0, trace["outcomes"]["error_count"])
            self.assertEqual(1, trace["writer"]["stage_counts"]["metadata_loop"])
            self.assertEqual(1, trace["writer"]["metadata_parallelism"])
            self.assertEqual(3, trace["writer"]["record_count"])
            self.assertEqual(3, trace["writer"]["wal_put"]["size_bytes"])
            self.assertEqual("orders", trace["groups"][0]["topic"])
            self.assertEqual(3, trace["groups"][0]["record_count"])

    def test_size_trigger_flushes_immediately(self) -> None:
        underlying = FakeSharedWriter()
        producer = BatchingProducer(
            underlying,
            max_bytes=3,
            max_delay_ms=10_000,
            max_buffer_bytes=12,
        )

        try:
            outcomes = producer.append_shared(
                [SharedAppendGroup(topic="orders", partition=0, payloads=[b"a", b"b", b"c"])]
            )
        finally:
            producer.close()

        result = outcomes[0]
        self.assertIsInstance(result, AppendResult)
        self.assertEqual((1, 3), (result.start_offset, result.end_offset))
        self.assertEqual(
            [[("orders", 0, [b"a", b"b", b"c"])]],
            underlying.shared_appends,
        )

    def test_time_trigger_flushes_pending_buffer(self) -> None:
        underlying = FakeSharedWriter()
        producer = BatchingProducer(
            underlying,
            max_bytes=100,
            max_delay_ms=200,
            max_buffer_bytes=400,
        )
        holder: dict[str, list[AppendResult | Exception]] = {}

        thread = threading.Thread(
            target=lambda: holder.setdefault(
                "outcomes",
                producer.append_shared(
                    [SharedAppendGroup(topic="orders", partition=0, payloads=[b"a"])]
                ),
            )
        )
        thread.start()
        time.sleep(0.05)
        self.assertEqual([], underlying.shared_appends)

        thread.join(timeout=2)
        producer.close()

        self.assertFalse(thread.is_alive())
        self.assertEqual(1, len(underlying.shared_appends))
        self.assertIn("outcomes", holder)

    def test_fanout_preserves_offsets_for_same_partition(self) -> None:
        underlying = FakeSharedWriter()
        producer = BatchingProducer(
            underlying,
            max_bytes=3,
            max_delay_ms=10_000,
            max_buffer_bytes=12,
        )
        holder: dict[str, list[AppendResult | Exception]] = {}

        thread_one = threading.Thread(
            target=lambda: holder.setdefault(
                "one",
                producer.append_shared(
                    [SharedAppendGroup(topic="orders", partition=0, payloads=[b"a"])]
                ),
            )
        )
        thread_two = threading.Thread(
            target=lambda: holder.setdefault(
                "two",
                producer.append_shared(
                    [SharedAppendGroup(topic="orders", partition=0, payloads=[b"b", b"c"])]
                ),
            )
        )

        thread_one.start()
        time.sleep(0.05)
        thread_two.start()
        thread_one.join(timeout=2)
        thread_two.join(timeout=2)
        producer.close()

        first = holder["one"][0]
        second = holder["two"][0]
        self.assertIsInstance(first, AppendResult)
        self.assertIsInstance(second, AppendResult)
        self.assertEqual((1, 1), (first.start_offset, first.end_offset))
        self.assertEqual((2, 3), (second.start_offset, second.end_offset))
        self.assertEqual(
            [[("orders", 0, [b"a", b"b", b"c"])]],
            underlying.shared_appends,
        )

    def test_tail_cache_is_populated_from_flushed_partition_group(self) -> None:
        underlying = FakeSharedWriter()
        tail_cache = BrokerTailCache(max_bytes=100)
        producer = BatchingProducer(
            underlying,
            max_bytes=3,
            max_delay_ms=10_000,
            max_buffer_bytes=12,
            tail_cache=tail_cache,
        )

        try:
            outcomes = producer.append_shared(
                [SharedAppendGroup(topic="orders", partition=0, payloads=[b"a", b"b", b"c"])]
            )
        finally:
            producer.close()

        self.assertIsInstance(outcomes[0], AppendResult)
        cached = tail_cache.read_records("orders", 0, 1, 100)
        self.assertIsNotNone(cached)
        assert cached is not None
        self.assertEqual([b"a", b"b", b"c"], [
            record.payload for record in cached.records
        ])
        self.assertEqual(4, cached.next_fetch_offset)

    def test_partition_failures_are_isolated(self) -> None:
        underlying = FakeSharedWriter()
        underlying.fail_partition("orders", 0, RuntimeError("fenced"))
        producer = BatchingProducer(
            underlying,
            max_bytes=2,
            max_delay_ms=10_000,
            max_buffer_bytes=12,
        )

        try:
            outcomes = producer.append_shared(
                [
                    SharedAppendGroup(topic="orders", partition=0, payloads=[b"a"]),
                    SharedAppendGroup(topic="payments", partition=1, payloads=[b"b"]),
                ]
            )
        finally:
            producer.close()

        self.assertIsInstance(outcomes[0], RuntimeError)
        self.assertIsInstance(outcomes[1], AppendResult)

    def test_backpressure_rejects_before_enqueue(self) -> None:
        underlying = FakeSharedWriter()
        metrics = LeaderlessLogMetrics()
        producer = BatchingProducer(
            underlying,
            max_bytes=4,
            max_delay_ms=10_000,
            max_buffer_bytes=5,
            metrics=metrics,
        )
        holder: dict[str, list[AppendResult | Exception]] = {}

        thread = threading.Thread(
            target=lambda: holder.setdefault(
                "outcomes",
                producer.append_shared(
                    [SharedAppendGroup(topic="orders", partition=0, payloads=[b"a", b"b", b"c"])]
                ),
            )
        )
        thread.start()
        time.sleep(0.05)

        with self.assertRaises(BackPressureRejected):
            producer.append_shared(
                [SharedAppendGroup(topic="payments", partition=1, payloads=[b"d", b"e", b"f"])]
            )

        producer.close()
        thread.join(timeout=2)
        self.assertFalse(thread.is_alive())
        self.assertIn("outcomes", holder)
        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["batching"]["backpressure_rejections"])

    def test_backpressure_counts_inflight_flush_bytes(self) -> None:
        class BlockingSharedWriter(FakeSharedWriter):
            def __init__(self) -> None:
                super().__init__()
                self.first_append_started = threading.Event()
                self.allow_first_append = threading.Event()
                self._append_call_count = 0

            def append_shared(
                self,
                groups: list[SharedAppendGroup],
            ) -> list[FakeAppendResult | Exception]:
                with self._lock:
                    self._append_call_count += 1
                    append_call_count = self._append_call_count
                if append_call_count == 1:
                    self.first_append_started.set()
                    self.allow_first_append.wait(timeout=2)
                return super().append_shared(groups)

        underlying = BlockingSharedWriter()
        metrics = LeaderlessLogMetrics()
        producer = BatchingProducer(
            underlying,
            max_bytes=3,
            max_delay_ms=10_000,
            max_buffer_bytes=5,
            metrics=metrics,
        )
        holder: dict[str, list[AppendResult | Exception]] = {}

        thread = threading.Thread(
            target=lambda: holder.setdefault(
                "outcomes",
                producer.append_shared(
                    [SharedAppendGroup(topic="orders", partition=0, payloads=[b"a", b"b", b"c"])]
                ),
            )
        )
        thread.start()
        self.assertTrue(underlying.first_append_started.wait(timeout=2))

        try:
            with self.assertRaises(BackPressureRejected):
                producer.append_shared(
                    [SharedAppendGroup(topic="payments", partition=1, payloads=[b"d", b"e", b"f"])]
                )
        finally:
            underlying.allow_first_append.set()
            producer.close()
            thread.join(timeout=2)

        self.assertFalse(thread.is_alive())
        self.assertIn("outcomes", holder)
        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["batching"]["backpressure_rejections"])

    def test_next_batch_queues_while_previous_flush_is_inflight(self) -> None:
        class BlockingSharedWriter(FakeSharedWriter):
            def __init__(self) -> None:
                super().__init__()
                self.first_append_started = threading.Event()
                self.allow_first_append = threading.Event()
                self._append_call_count = 0

            def append_shared(
                self,
                groups: list[SharedAppendGroup],
            ) -> list[FakeAppendResult | Exception]:
                with self._lock:
                    self._append_call_count += 1
                    append_call_count = self._append_call_count
                if append_call_count == 1:
                    self.first_append_started.set()
                    self.allow_first_append.wait(timeout=2)
                return super().append_shared(groups)

        underlying = BlockingSharedWriter()
        metrics = LeaderlessLogMetrics()
        producer = BatchingProducer(
            underlying,
            max_bytes=3,
            max_delay_ms=10_000,
            max_buffer_bytes=6,
            metrics=metrics,
        )
        holder: dict[str, list[AppendResult | Exception]] = {}
        errors: list[Exception] = []

        first_thread = threading.Thread(
            target=lambda: holder.setdefault(
                "first",
                producer.append_shared(
                    [SharedAppendGroup(topic="orders", partition=0, payloads=[b"a", b"b", b"c"])]
                ),
            )
        )
        first_thread.start()
        self.assertTrue(underlying.first_append_started.wait(timeout=2))

        def append_second() -> None:
            try:
                holder["second"] = producer.append_shared(
                    [SharedAppendGroup(topic="payments", partition=1, payloads=[b"d", b"e", b"f"])]
                )
            except Exception as exc:  # pragma: no cover - test helper
                errors.append(exc)

        second_thread = threading.Thread(target=append_second)
        second_thread.start()
        time.sleep(0.05)
        snapshot = _snapshot(metrics)
        self.assertEqual(6, snapshot["batching"]["buffered_payload_bytes_current"])
        self.assertEqual(0, snapshot["batching"]["queued_payload_bytes_current"])
        self.assertEqual(6, snapshot["batching"]["inflight_flush_bytes_current"])
        self.assertEqual(0, snapshot["batching"]["pending_batches_current"])
        self.assertEqual(0, snapshot["batching"]["sealed_batches_current"])
        self.assertEqual(2, snapshot["batching"]["waiters_current"])
        self.assertEqual(3, snapshot["batching"]["committing_bytes_current"])
        self.assertEqual(3, snapshot["batching"]["uploaded_commit_queue_bytes_current"])
        self.assertEqual(0, snapshot["batching"]["uploading_bytes_current"])

        underlying.allow_first_append.set()
        producer.close()
        first_thread.join(timeout=2)
        second_thread.join(timeout=2)

        self.assertFalse(first_thread.is_alive())
        self.assertFalse(second_thread.is_alive())
        self.assertEqual([], errors)
        self.assertIn("first", holder)
        self.assertIn("second", holder)
        self.assertEqual(
            [
                [("orders", 0, [b"a", b"b", b"c"])],
                [("payments", 1, [b"d", b"e", b"f"])],
            ],
            underlying.shared_appends,
        )

    def test_parallel_upload_can_run_while_previous_commit_is_blocked(self) -> None:
        class SplitPhaseWriter(FakeSharedWriter):
            def __init__(self) -> None:
                super().__init__()
                self.first_commit_started = threading.Event()
                self.second_upload_started = threading.Event()
                self.allow_first_commit = threading.Event()
                self._commit_call_count = 0

            def prepare_shared_upload(
                self,
                groups: list[SharedAppendGroup],
            ) -> list[SharedAppendGroup]:
                return list(groups)

            def upload_prepared_shared(
                self,
                prepared: list[SharedAppendGroup],
            ) -> list[SharedAppendGroup]:
                if prepared[0].topic == "payments":
                    self.second_upload_started.set()
                return prepared

            def commit_uploaded_shared(
                self,
                uploaded: list[SharedAppendGroup],
            ) -> list[FakeAppendResult | Exception]:
                with self._lock:
                    self._commit_call_count += 1
                    commit_call_count = self._commit_call_count
                if commit_call_count == 1:
                    self.first_commit_started.set()
                    self.allow_first_commit.wait(timeout=2)
                return super().append_shared(uploaded)

        underlying = SplitPhaseWriter()
        metrics = LeaderlessLogMetrics()
        producer = BatchingProducer(
            underlying,
            max_bytes=3,
            max_delay_ms=10_000,
            max_buffer_bytes=12,
            upload_parallelism=2,
            metrics=metrics,
        )
        holder: dict[str, list[AppendResult | Exception]] = {}

        first_thread = threading.Thread(
            target=lambda: holder.setdefault(
                "first",
                producer.append_shared(
                    [SharedAppendGroup(topic="orders", partition=0, payloads=[b"a", b"b", b"c"])]
                ),
            )
        )
        second_thread = threading.Thread(
            target=lambda: holder.setdefault(
                "second",
                producer.append_shared(
                    [SharedAppendGroup(topic="payments", partition=1, payloads=[b"d", b"e", b"f"])]
                ),
            )
        )

        first_thread.start()
        self.assertTrue(underlying.first_commit_started.wait(timeout=2))

        second_thread.start()
        self.assertTrue(underlying.second_upload_started.wait(timeout=2))
        snapshot = _snapshot(metrics)
        self.assertEqual(3, snapshot["batching"]["uploaded_commit_queue_bytes_current"])
        self.assertEqual(3, snapshot["batching"]["committing_bytes_current"])

        underlying.allow_first_commit.set()
        producer.close()
        first_thread.join(timeout=2)
        second_thread.join(timeout=2)

        self.assertFalse(first_thread.is_alive())
        self.assertFalse(second_thread.is_alive())
        self.assertIn("first", holder)
        self.assertIn("second", holder)
        self.assertEqual(
            [
                [("orders", 0, [b"a", b"b", b"c"])],
                [("payments", 1, [b"d", b"e", b"f"])],
            ],
            underlying.shared_appends,
        )

    def test_metrics_record_size_trigger_flush(self) -> None:
        underlying = FakeSharedWriter()
        metrics = LeaderlessLogMetrics()
        producer = BatchingProducer(
            underlying,
            max_bytes=3,
            max_delay_ms=10_000,
            max_buffer_bytes=12,
            metrics=metrics,
        )

        try:
            producer.append_shared(
                [SharedAppendGroup(topic="orders", partition=0, payloads=[b"a", b"b", b"c"])]
            )
        finally:
            producer.close()

        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["batching"]["batch_flush_count"])
        self.assertEqual(1, snapshot["batching"]["batch_flush_count_by_trigger"]["size"])
        self.assertEqual(0, snapshot["batching"]["buffered_payload_bytes_current"])
        self.assertEqual(1, snapshot["batching"]["seal_to_flush_start_seconds"]["count"])
        self.assertEqual(3, snapshot["batching"]["records_per_flush_total"])
        self.assertEqual(3, snapshot["batching"]["bytes_per_flush_total"])

    def test_metrics_record_queue_wait_and_current_waiters(self) -> None:
        underlying = FakeSharedWriter()
        metrics = LeaderlessLogMetrics()
        producer = BatchingProducer(
            underlying,
            max_bytes=8,
            max_delay_ms=50,
            max_buffer_bytes=16,
            metrics=metrics,
        )
        holder: dict[str, list[AppendResult | Exception]] = {}

        thread = threading.Thread(
            target=lambda: holder.setdefault(
                "outcomes",
                producer.append_shared(
                    [SharedAppendGroup(topic="orders", partition=0, payloads=[b"a"])]
                ),
            )
        )
        thread.start()

        try:
            time.sleep(0.02)
            snapshot = _snapshot(metrics)
            self.assertEqual(1, snapshot["batching"]["waiters_current"])
            self.assertEqual(1, snapshot["batching"]["pending_batches_current"])
            self.assertEqual(0, snapshot["batching"]["sealed_batches_current"])
            self.assertEqual(1, snapshot["batching"]["queued_payload_bytes_current"])
            self.assertEqual(0, snapshot["batching"]["inflight_flush_bytes_current"])
            self.assertGreater(snapshot["batching"]["oldest_pending_batch_age_seconds"], 0.0)

            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())
            self.assertIn("outcomes", holder)
        finally:
            producer.close()

        snapshot = _snapshot(metrics)
        self.assertEqual(0, snapshot["batching"]["waiters_current"])
        self.assertEqual(1, snapshot["batching"]["batch_queue_wait_seconds"]["count"])
        self.assertEqual(1, snapshot["batching"]["seal_to_flush_start_seconds"]["count"])

    def test_close_drains_pending_buffer(self) -> None:
        underlying = FakeSharedWriter()
        producer = BatchingProducer(
            underlying,
            max_bytes=100,
            max_delay_ms=10_000,
            max_buffer_bytes=100,
        )
        holder: dict[str, list[AppendResult | Exception]] = {}

        thread = threading.Thread(
            target=lambda: holder.setdefault(
                "outcomes",
                producer.append_shared(
                    [SharedAppendGroup(topic="orders", partition=0, payloads=[b"a"])]
                ),
            )
        )
        thread.start()
        time.sleep(0.05)
        producer.close()
        thread.join(timeout=2)

        self.assertFalse(thread.is_alive())
        self.assertEqual(1, len(underlying.shared_appends))
        self.assertTrue(underlying.closed)
        self.assertIn("outcomes", holder)


class BrokerHttpMetricsTest(unittest.TestCase):
    def test_consume_endpoint_parses_request_and_returns_response(self) -> None:
        metrics = LeaderlessLogMetrics()
        consume_service = FakeConsumeService(
            response={
                "results": [
                    {
                        "topic": "orders",
                        "partition": 0,
                        "ok": True,
                        "high_watermark": 3,
                        "start_offset": 1,
                        "end_offset": 1,
                        "next_fetch_offset": 2,
                        "record_count": 1,
                        "records": [{"offset": 1, "payload": "alpha"}],
                    }
                ],
                "success_count": 1,
                "error_count": 0,
            }
        )
        server = BrokerHTTPServer(
            ("127.0.0.1", 0),
            None,
            consume_service=consume_service,
            roles=("read",),
            s3_bucket_usage_refresher=_NoOpRefresher(),
            metrics=metrics,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        try:
            port = server.server_address[1]
            body = json.dumps(
                {
                    "topic_partitions": [
                        {
                            "topic": "orders",
                            "partition": 0,
                            "fetch_offset": 1,
                            "partition_max_bytes": 2048,
                        }
                    ],
                    "max_wait_ms": 25,
                    "min_bytes": 1,
                    "max_bytes": 4096,
                }
            )
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            connection.request(
                "POST",
                "/consume",
                body=body,
                headers={"Content-Type": "application/json", "Content-Length": str(len(body))},
            )
            response = connection.getresponse()
            payload = json.loads(response.read().decode("utf-8"))
            connection.close()

            self.assertEqual(200, response.status)
            self.assertEqual(1, payload["success_count"])
            self.assertEqual(1, len(consume_service.requests))
            request = consume_service.requests[0]
            self.assertEqual(25, request.max_wait_ms)
            self.assertEqual(1, request.min_bytes)
            self.assertEqual(4096, request.max_bytes)
            self.assertEqual("orders", request.batches[0].topic)
            self.assertEqual(0, request.batches[0].partition)
            self.assertEqual(1, request.batches[0].fetch_offset)
            self.assertEqual(2048, request.batches[0].partition_max_bytes)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())

    def test_consume_endpoint_returns_503_for_backpressure(self) -> None:
        metrics = LeaderlessLogMetrics()
        consume_service = FakeConsumeService()
        consume_service.raise_exc = ConsumeBackpressureRejected("consume backpressure")
        server = BrokerHTTPServer(
            ("127.0.0.1", 0),
            None,
            consume_service=consume_service,
            roles=("read",),
            s3_bucket_usage_refresher=_NoOpRefresher(),
            metrics=metrics,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        try:
            port = server.server_address[1]
            body = json.dumps(
                {
                    "topic_partitions": [
                        {"topic": "orders", "partition": 0, "fetch_offset": 1}
                    ]
                }
            )
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            connection.request(
                "POST",
                "/consume",
                body=body,
                headers={"Content-Type": "application/json", "Content-Length": str(len(body))},
            )
            response = connection.getresponse()
            payload = json.loads(response.read().decode("utf-8"))
            connection.close()

            self.assertEqual(503, response.status)
            self.assertEqual("consume backpressure", payload["error"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())

    def test_consume_endpoint_is_not_found_without_read_role(self) -> None:
        writer = FakeSharedWriter()
        metrics = LeaderlessLogMetrics()
        server = BrokerHTTPServer(
            ("127.0.0.1", 0),
            BrokerProduceService(writer, metrics=metrics),
            roles=("write",),
            s3_bucket_usage_refresher=_NoOpRefresher(),
            metrics=metrics,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        try:
            port = server.server_address[1]
            body = json.dumps(
                {
                    "topic_partitions": [
                        {"topic": "orders", "partition": 0, "fetch_offset": 1}
                    ]
                }
            )
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            connection.request(
                "POST",
                "/consume",
                body=body,
                headers={"Content-Type": "application/json", "Content-Length": str(len(body))},
            )
            response = connection.getresponse()
            payload = json.loads(response.read().decode("utf-8"))
            connection.close()

            self.assertEqual(404, response.status)
            self.assertEqual("not found", payload["error"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())

    def test_metrics_endpoint_tracks_inflight_requests(self) -> None:
        append_started = threading.Event()
        allow_finish = threading.Event()

        class BlockingWriter(FakeSharedWriter):
            def append_shared(
                self,
                groups: list[SharedAppendGroup],
            ) -> list[FakeAppendResult | Exception]:
                append_started.set()
                allow_finish.wait(timeout=2)
                return super().append_shared(groups)

        writer = BlockingWriter()
        metrics = LeaderlessLogMetrics()
        server = BrokerHTTPServer(
            ("127.0.0.1", 0),
            BrokerProduceService(writer, metrics=metrics),
            s3_bucket_usage_refresher=_NoOpRefresher(),
            metrics=metrics,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        response_holder: dict[str, int] = {}

        try:
            port = server.server_address[1]

            def send_request() -> None:
                connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
                body = json.dumps(
                    {
                        "topic_partitions": [
                            {"topic": "orders", "partition": 0, "records": ["alpha"]}
                        ]
                    }
                )
                connection.request(
                    "POST",
                    "/produce",
                    body=body,
                    headers={"Content-Type": "application/json", "Content-Length": str(len(body))},
                )
                response = connection.getresponse()
                response_holder["status"] = response.status
                response.read()
                connection.close()

            request_thread = threading.Thread(target=send_request)
            request_thread.start()

            self.assertTrue(append_started.wait(timeout=2))
            snapshot = _snapshot(metrics)
            self.assertEqual(1, snapshot["http"]["inflight_requests"])

            allow_finish.set()
            request_thread.join(timeout=2)
            self.assertFalse(request_thread.is_alive())
            self.assertEqual(200, response_holder.get("status"))

            snapshot = _snapshot(metrics)
            self.assertEqual(0, snapshot["http"]["inflight_requests"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())

    def test_health_endpoint_exposes_broker_identity(self) -> None:
        writer = FakeSharedWriter()
        metrics = LeaderlessLogMetrics()
        server = BrokerHTTPServer(
            ("127.0.0.1", 0),
            BrokerProduceService(writer, metrics=metrics),
            s3_bucket_usage_refresher=_NoOpRefresher(),
            metrics=metrics,
            broker_id="broker-a",
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        try:
            port = server.server_address[1]
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            connection.request("GET", "/health")
            response = connection.getresponse()
            payload = json.loads(response.read().decode("utf-8"))
            self.assertEqual(200, response.status)
            self.assertEqual("broker-a", payload["broker_id"])
            self.assertEqual("127.0.0.1", payload["host"])
            self.assertEqual(port, payload["port"])
            connection.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())

    def test_metrics_endpoint_exposes_http_counters(self) -> None:
        writer = FakeSharedWriter()
        metrics = LeaderlessLogMetrics()
        server = BrokerHTTPServer(
            ("127.0.0.1", 0),
            BrokerProduceService(writer, metrics=metrics),
            s3_bucket_usage_refresher=_NoOpRefresher(),
            metrics=metrics,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        try:
            port = server.server_address[1]
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            body = json.dumps(
                {
                    "topic_partitions": [
                        {"topic": "orders", "partition": 0, "records": ["alpha", "beta"]}
                    ]
                }
            )
            connection.request(
                "POST",
                "/produce",
                body=body,
                headers={"Content-Type": "application/json", "Content-Length": str(len(body))},
            )
            response = connection.getresponse()
            self.assertEqual(200, response.status)
            response.read()
            connection.close()

            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            connection.request("GET", "/metrics")
            response = connection.getresponse()
            payload = json.loads(response.read().decode("utf-8"))
            self.assertEqual(200, response.status)
            self.assertEqual(LeaderlessLogMetrics.CONTENT_TYPE, response.getheader("Content-Type"))
            self.assertEqual(f"127.0.0.1:{port}", payload["broker"]["broker_id"])
            self.assertEqual(5, payload["broker"]["http_request_queue_size"])
            self.assertEqual(1, payload["http"]["accepted_produce_requests"])
            self.assertEqual(1, payload["http"]["response_status_counts"]["200"])
            self.assertEqual(2, payload["http"]["records_accepted"])
            self.assertEqual(9, payload["http"]["request_payload_bytes_accepted"])
            connection.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())

    def test_broker_http_server_accepts_configured_request_queue_size(self) -> None:
        writer = FakeSharedWriter()
        metrics = LeaderlessLogMetrics()
        server = BrokerHTTPServer(
            ("127.0.0.1", 0),
            BrokerProduceService(writer, metrics=metrics),
            s3_bucket_usage_refresher=_NoOpRefresher(),
            metrics=metrics,
            request_queue_size=1024,
        )
        try:
            self.assertEqual(1024, server.request_queue_size)
            snapshot = _snapshot(metrics)
            self.assertEqual(1024, snapshot["broker"]["http_request_queue_size"])
        finally:
            server.server_close()

    def test_metrics_endpoint_refreshes_s3_bucket_usage(self) -> None:
        writer = FakeSharedWriter()
        metrics = LeaderlessLogMetrics()

        class FakeRefresher:
            def __init__(self) -> None:
                self.calls = 0

            def schedule_refresh_if_stale(self) -> bool:
                self.calls += 1
                metrics.observe_s3_operation(
                    operation="list",
                    result="success",
                    duration_seconds=0.01,
                )
                metrics.observe_s3_bucket_usage_refresh(
                    refreshed_at_ms=1234,
                    success=True,
                    object_count=5,
                    stored_bytes=321,
                )
                return True

        refresher = FakeRefresher()
        server = BrokerHTTPServer(
            ("127.0.0.1", 0),
            BrokerProduceService(writer, metrics=metrics),
            s3_bucket_usage_refresher=refresher,
            metrics=metrics,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        try:
            port = server.server_address[1]
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            connection.request("GET", "/metrics")
            response = connection.getresponse()
            payload = json.loads(response.read().decode("utf-8"))
            connection.close()

            self.assertEqual(200, response.status)
            self.assertEqual(1, refresher.calls)
            self.assertEqual(5, payload["s3"]["billing"]["bucket_object_count"])
            self.assertEqual(321, payload["s3"]["billing"]["bucket_stored_bytes"])
            self.assertEqual(1, payload["s3"]["operations"]["list"]["success"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())

    def test_request_trace_file_and_stage_metrics_capture_produce_path(self) -> None:
        writer = FakeSharedWriter()
        metrics = LeaderlessLogMetrics()
        with tempfile.TemporaryDirectory() as tmpdir:
            trace_path = Path(tmpdir) / "broker-000-request-trace.jsonl"
            server = BrokerHTTPServer(
                ("127.0.0.1", 0),
                BrokerProduceService(writer, metrics=metrics),
                s3_bucket_usage_refresher=_NoOpRefresher(),
                metrics=metrics,
                broker_id="broker-000",
                request_trace_path=trace_path,
            )
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()

            try:
                port = server.server_address[1]
                connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
                body = json.dumps(
                    {
                        "topic_partitions": [
                            {"topic": "orders", "partition": 0, "records": ["alpha"]}
                        ]
                    }
                )
                connection.request(
                    "POST",
                    "/produce",
                    body=body,
                    headers={
                        "Content-Type": "application/json",
                        "Content-Length": str(len(body)),
                        "X-Llog-Request-Id": "req-123",
                    },
                )
                response = connection.getresponse()
                self.assertEqual(200, response.status)
                response.read()
                connection.close()

                trace_lines = trace_path.read_text(encoding="utf-8").splitlines()
                self.assertEqual(1, len(trace_lines))
                trace = json.loads(trace_lines[0])
                self.assertEqual("req-123", trace["request_id"])
                self.assertEqual("broker-000", trace["broker_id"])
                self.assertEqual(200, trace["status"])
                self.assertEqual("success", trace["result"])
                self.assertEqual(1, trace["request"]["topic_partition_count"])
                self.assertEqual(1, trace["request"]["record_count"])
                self.assertIn("read_body", trace["stages"])
                self.assertIn("json_decode", trace["stages"])
                self.assertIn("parse_batches", trace["stages"])
                self.assertIn("initialize_partitions", trace["stages"])
                self.assertIn("append_shared", trace["stages"])
                self.assertIn("produce_total", trace["stages"])
                self.assertIn("response_encode", trace["stages"])
                self.assertIn("response_write", trace["stages"])
                self.assertIn("request_total", trace["stages"])

                snapshot = _snapshot(metrics)
                request_stages = snapshot["http"]["request_stage_duration_seconds"]
                self.assertEqual(1, request_stages["read_body:success"]["count"])
                self.assertEqual(1, request_stages["append_shared:success"]["count"])
                self.assertEqual(1, request_stages["request_total:success"]["count"])
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)
                self.assertFalse(thread.is_alive())

    def test_request_trace_file_captures_consume_response_details(self) -> None:
        metrics = LeaderlessLogMetrics()
        consume_service = FakeConsumeService(
            response={
                "results": [
                    {
                        "topic": "orders",
                        "partition": 0,
                        "ok": True,
                        "high_watermark": 9,
                        "start_offset": 1,
                        "end_offset": 3,
                        "next_fetch_offset": 4,
                        "record_count": 2,
                        "records": [
                            {"offset": 1, "payload": "alpha"},
                            {"offset": 2, "base64": "AAE="},
                        ],
                    },
                    {
                        "topic": "orders",
                        "partition": 1,
                        "ok": False,
                        "high_watermark": 4,
                        "error_type": "OffsetOutOfRange",
                        "error": "offset 12 is past the high watermark",
                    },
                ],
                "success_count": 1,
                "error_count": 1,
            }
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            trace_path = Path(tmpdir) / "consumer-000-request-trace.jsonl"
            server = BrokerHTTPServer(
                ("127.0.0.1", 0),
                None,
                consume_service=consume_service,
                roles=("read",),
                s3_bucket_usage_refresher=_NoOpRefresher(),
                metrics=metrics,
                broker_id="consumer-000",
                request_trace_path=trace_path,
            )
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()

            try:
                port = server.server_address[1]
                body = json.dumps(
                    {
                        "topic_partitions": [
                            {
                                "topic": "orders",
                                "partition": 0,
                                "fetch_offset": 1,
                                "partition_max_bytes": 2048,
                            },
                            {
                                "topic": "orders",
                                "partition": 1,
                                "fetch_offset": 12,
                                "partition_max_bytes": 1024,
                            },
                        ],
                        "max_wait_ms": 250,
                        "min_bytes": 1024,
                        "max_bytes": 4096,
                    }
                )
                connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
                connection.request(
                    "POST",
                    "/consume",
                    body=body,
                    headers={
                        "Content-Type": "application/json",
                        "Content-Length": str(len(body)),
                        "X-Llog-Request-Id": "consume-req-123",
                    },
                )
                response = connection.getresponse()
                self.assertEqual(200, response.status)
                response.read()
                connection.close()

                trace_lines = trace_path.read_text(encoding="utf-8").splitlines()
                self.assertEqual(1, len(trace_lines))
                trace = json.loads(trace_lines[0])
                self.assertEqual("consume-req-123", trace["request_id"])
                self.assertEqual("consumer-000", trace["broker_id"])
                self.assertEqual("/consume", trace["path"])
                self.assertEqual(200, trace["status"])
                self.assertEqual(2, trace["request"]["topic_partition_count"])
                self.assertEqual(1, trace["request"]["min_fetch_offset"])
                self.assertEqual(12, trace["request"]["max_fetch_offset"])
                self.assertEqual(3072, trace["request"]["total_partition_max_bytes"])
                self.assertEqual(250, trace["request"]["max_wait_ms"])
                self.assertEqual(1024, trace["request"]["min_bytes"])
                self.assertEqual(4096, trace["request"]["max_bytes"])
                self.assertEqual(2, len(trace["request"]["topic_partitions"]))
                self.assertEqual(1, trace["response"]["success_count"])
                self.assertEqual(1, trace["response"]["error_count"])
                self.assertEqual(1, trace["response"]["ok_partition_count"])
                self.assertEqual(1, trace["response"]["error_partition_count"])
                self.assertEqual(1, trace["response"]["error_types"]["OffsetOutOfRange"])
                self.assertEqual(2, trace["response"]["returned_record_count"])
                self.assertEqual(7, trace["response"]["returned_bytes"])
                self.assertEqual(2, len(trace["response"]["partitions"]))
                self.assertIn("parse_consume", trace["stages"])
                self.assertIn("consume_total", trace["stages"])
                self.assertIn("response_encode", trace["stages"])
                self.assertIn("request_total", trace["stages"])

                snapshot = _snapshot(metrics)
                request_stages = snapshot["http"]["request_stage_duration_seconds"]
                self.assertEqual(1, request_stages["parse_consume:success"]["count"])
                self.assertEqual(1, request_stages["consume_total:success"]["count"])
                self.assertEqual(1, request_stages["request_total:success"]["count"])
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)
                self.assertFalse(thread.is_alive())

    def test_transport_trace_file_captures_parse_request_failures(self) -> None:
        writer = FakeSharedWriter()
        metrics = LeaderlessLogMetrics()
        with tempfile.TemporaryDirectory() as tmpdir:
            trace_path = Path(tmpdir) / "broker-000-http-transport-trace.jsonl"
            server = BrokerHTTPServer(
                ("127.0.0.1", 0),
                BrokerProduceService(writer, metrics=metrics),
                s3_bucket_usage_refresher=_NoOpRefresher(),
                metrics=metrics,
                broker_id="broker-000",
                transport_trace_path=trace_path,
            )
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()

            try:
                port = server.server_address[1]
                with socket.create_connection(("127.0.0.1", port), timeout=2) as conn:
                    conn.sendall(b"GET / HTTP/2.0\r\nHost: example\r\n\r\n")
                    conn.recv(4096)

                trace_lines = trace_path.read_text(encoding="utf-8").splitlines()
                self.assertEqual(1, len(trace_lines))
                trace = json.loads(trace_lines[0])
                self.assertEqual("broker-000", trace["broker_id"])
                self.assertEqual("parse_request", trace["stage"])
                self.assertEqual("rejected", trace["error_kind"])
                self.assertEqual("ParseRequestRejected", trace["error_type"])
                self.assertEqual(505, trace["status"])
                self.assertEqual("GET / HTTP/2.0", trace["requestline"])

                snapshot = _snapshot(metrics)
                deadline = time.time() + 2
                while (
                    snapshot["http"]["connections_closed_total"] != 1
                    and time.time() < deadline
                ):
                    time.sleep(0.01)
                    snapshot = _snapshot(metrics)
                self.assertEqual(1, snapshot["http"]["connections_accepted_total"])
                self.assertEqual(1, snapshot["http"]["connections_closed_total"])
                self.assertEqual(
                    1,
                    snapshot["http"]["transport_errors_total"][
                        "parse_request:rejected:ParseRequestRejected"
                    ],
                )
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)
                self.assertFalse(thread.is_alive())

    def test_metrics_prometheus_endpoint_exposes_prometheus_text(self) -> None:
        writer = FakeSharedWriter()
        metrics = LeaderlessLogMetrics()
        server = BrokerHTTPServer(
            ("127.0.0.1", 0),
            BrokerProduceService(writer, metrics=metrics),
            s3_bucket_usage_refresher=_NoOpRefresher(),
            metrics=metrics,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        try:
            port = server.server_address[1]
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            body = json.dumps(
                {
                    "topic_partitions": [
                        {"topic": "orders", "partition": 0, "records": ["alpha", "beta"]}
                    ]
                }
            )
            connection.request(
                "POST",
                "/produce",
                body=body,
                headers={"Content-Type": "application/json", "Content-Length": str(len(body))},
            )
            response = connection.getresponse()
            self.assertEqual(200, response.status)
            response.read()
            connection.close()

            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            connection.request("GET", "/metrics/prometheus")
            response = connection.getresponse()
            payload = response.read().decode("utf-8")
            self.assertEqual(200, response.status)
            self.assertEqual(
                LeaderlessLogMetrics.PROMETHEUS_CONTENT_TYPE,
                response.getheader("Content-Type"),
            )
            self.assertIn('leaderless_log_produce_requests_total{result="accepted"} 1', payload)
            self.assertIn("leaderless_log_inflight_requests 0", payload)
            self.assertIn("leaderless_log_batch_queue_wait_seconds_count 0", payload)
            connection.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())


class LeaderlessLogWriterMetricsTest(unittest.TestCase):
    def test_initialize_partition_indexes_control_record_for_discovery(self) -> None:
        writer = object.__new__(LeaderlessLogWriter)
        writer._root_prefix = "llog"  # type: ignore[attr-defined]
        writer._last_append_trace = None  # type: ignore[attr-defined]
        writer._last_append_trace_lock = threading.Lock()  # type: ignore[attr-defined]
        calls: list[dict[str, object]] = []

        def fake_oxia_put(operation: str, key: str, value: bytes, **kwargs: object) -> None:
            calls.append(
                {
                    "operation": operation,
                    "key": key,
                    "value": json.loads(value.decode("utf-8")),
                    "kwargs": kwargs,
                }
            )

        writer._oxia_put = fake_oxia_put  # type: ignore[attr-defined]

        writer.initialize_partition("orders", 0)

        self.assertEqual(
            "llog/orders/partitions/0/meta/control",
            calls[0]["key"],
        )
        self.assertEqual(
            {
                "leaderless-log-partitions": "llog/partition-controls/orders:00000000000000000000"
            },
            calls[0]["kwargs"]["secondary_indexes"],  # type: ignore[index]
        )
        self.assertEqual(
            "llog/orders/partitions/0/meta/compaction-cursor",
            calls[1]["key"],
        )
        self.assertIsNone(calls[1]["kwargs"]["secondary_indexes"])  # type: ignore[index]

    def test_shared_wal_blob_size_is_exported(self) -> None:
        metrics = LeaderlessLogMetrics()
        writer = object.__new__(LeaderlessLogWriter)
        writer._metrics = metrics  # type: ignore[attr-defined]
        writer._metadata_parallelism = 1  # type: ignore[attr-defined]
        writer._metadata_executor = None  # type: ignore[attr-defined]
        writer._last_append_trace = None  # type: ignore[attr-defined]
        writer._last_append_trace_lock = threading.Lock()  # type: ignore[attr-defined]
        writer._prepare_shared_groups = lambda groups: [  # type: ignore[attr-defined]
            types.SimpleNamespace(
                input_index=0,
                tp=types.SimpleNamespace(topic="orders", partition=0),
                payloads=[b"a", b"b"],
                msg_count=2,
            )
        ]
        writer._now_ms = lambda: 123  # type: ignore[attr-defined]
        writer._encode_shared_blob = lambda groups, created_at_ms: (  # type: ignore[attr-defined]
            b"x" * 64,
            [types.SimpleNamespace(encoding="bytes-batch-v1", body_offset=0, body_length=2)],
        )
        writer._write_shared_wal_blob = lambda blob_id, blob: "s3://bucket/blob"  # type: ignore[attr-defined]
        writer._reserve_offsets = lambda *args, **kwargs: types.SimpleNamespace(  # type: ignore[attr-defined]
            append_id="append-1",
            start_offset=1,
            end_offset=2,
            msg_count=2,
            to_index_entry=lambda: object(),
        )
        writer._put_index_entry = lambda *args, **kwargs: "index/orders/0/2"  # type: ignore[attr-defined]
        writer._clear_pending_if_matches = lambda *args, **kwargs: None  # type: ignore[attr-defined]

        outcomes = writer.append_shared(
            [SharedAppendGroup(topic="orders", partition=0, payloads=[b"a", b"b"])]
        )

        self.assertEqual(1, len(outcomes))
        self.assertIsInstance(outcomes[0], AppendResult)
        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["batching"]["shared_wal_blob_count"])
        self.assertEqual(64, snapshot["batching"]["shared_wal_blob_bytes_total"])
        self.assertEqual(1, snapshot["writer"]["append_shared_calls"])
        self.assertEqual(1, snapshot["writer"]["append_shared_groups_total"])
        self.assertEqual(2, snapshot["writer"]["append_shared_records_total"])
        self.assertEqual(2, snapshot["writer"]["append_shared_payload_bytes_total"])
        self.assertEqual(
            1,
            snapshot["writer"]["stage_duration_seconds"]["encode_shared_blob:success"]["count"],
        )
        self.assertEqual(
            1,
            snapshot["writer"]["stage_duration_seconds"]["write_shared_wal_blob:success"]["count"],
        )
        self.assertEqual(
            1,
            snapshot["writer"]["stage_duration_seconds"]["metadata_loop:success"]["count"],
        )
        self.assertEqual(
            1,
            snapshot["writer"]["batch_oxia_write_duration_seconds"]["success"]["count"],
        )
        self.assertEqual(
            1,
            snapshot["writer"]["stage_duration_seconds"]["reserve_offsets:success"]["count"],
        )
        self.assertEqual(
            1,
            snapshot["writer"]["stage_duration_seconds"]["put_index_entry:success"]["count"],
        )
        self.assertEqual(
            1,
            snapshot["writer"]["stage_duration_seconds"]["clear_pending:success"]["count"],
        )


class LeaderlessLogWriterMetadataParallelismTest(unittest.TestCase):
    @staticmethod
    def _make_writer(
        *,
        metadata_parallelism: int,
        metrics: LeaderlessLogMetrics | None = None,
        executor: ThreadPoolExecutor | None = None,
    ) -> LeaderlessLogWriter:
        writer = object.__new__(LeaderlessLogWriter)
        writer._metrics = metrics  # type: ignore[attr-defined]
        writer._root_prefix = "llog"  # type: ignore[attr-defined]
        writer._metadata_parallelism = metadata_parallelism  # type: ignore[attr-defined]
        writer._metadata_executor = executor  # type: ignore[attr-defined]
        writer._last_append_trace = None  # type: ignore[attr-defined]
        writer._last_append_trace_lock = threading.Lock()  # type: ignore[attr-defined]
        writer._now_ms = lambda: 123  # type: ignore[attr-defined]
        writer._write_shared_wal_blob = lambda blob_id, blob: "s3://bucket/blob"  # type: ignore[attr-defined]
        return writer

    @staticmethod
    def _install_fake_groups(
        writer: LeaderlessLogWriter,
        *,
        groups: list[tuple[str, int]],
    ) -> None:
        prepared = [
            types.SimpleNamespace(
                input_index=index,
                tp=types.SimpleNamespace(topic=topic, partition=partition),
                payloads=[b"a"],
                msg_count=1,
            )
            for index, (topic, partition) in enumerate(groups)
        ]
        layouts = [
            types.SimpleNamespace(encoding="bytes-batch-v1", body_offset=0, body_length=1)
            for _ in groups
        ]
        writer._prepare_shared_groups = lambda incoming: list(prepared)  # type: ignore[attr-defined]
        writer._encode_shared_blob = lambda groups, created_at_ms: (b"x" * 16, layouts)  # type: ignore[attr-defined]

    def test_default_metadata_parallelism_is_sequential(self) -> None:
        metrics = LeaderlessLogMetrics()
        writer = self._make_writer(metadata_parallelism=1, metrics=metrics)
        self._install_fake_groups(writer, groups=[("orders", 0), ("orders", 1)])

        commit_threads: list[str] = []

        def fake_reserve_offsets(*args, **kwargs) -> types.SimpleNamespace:
            commit_threads.append(threading.current_thread().name)
            return types.SimpleNamespace(
                append_id="append",
                start_offset=1,
                end_offset=1,
                msg_count=1,
                to_index_entry=lambda: object(),
            )

        writer._reserve_offsets = fake_reserve_offsets  # type: ignore[attr-defined]
        writer._put_index_entry = lambda *args, **kwargs: "index"  # type: ignore[attr-defined]
        writer._clear_pending_if_matches = lambda *args, **kwargs: None  # type: ignore[attr-defined]

        outcomes = writer.append_shared(
            [
                SharedAppendGroup(topic="orders", partition=0, payloads=[b"a"]),
                SharedAppendGroup(topic="orders", partition=1, payloads=[b"a"]),
            ]
        )

        self.assertEqual(2, len(outcomes))
        self.assertTrue(all(isinstance(o, AppendResult) for o in outcomes))
        main_thread = threading.current_thread().name
        self.assertEqual([main_thread, main_thread], commit_threads)
        trace = writer.consume_last_append_trace()
        self.assertIsNotNone(trace)
        assert trace is not None
        self.assertEqual("success", trace["result"])
        self.assertEqual(2, trace["group_count"])
        self.assertEqual(2, trace["stage_counts"]["reserve_offsets"])
        self.assertEqual(1, trace["stage_counts"]["metadata_loop"])
        self.assertEqual(1, trace["metadata_parallelism"])
        self.assertIn("write_shared_wal_blob", trace["stage_duration_seconds"])

    def test_parallel_metadata_runs_commits_concurrently(self) -> None:
        metrics = LeaderlessLogMetrics()
        executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="test-metadata")
        try:
            writer = self._make_writer(
                metadata_parallelism=4,
                metrics=metrics,
                executor=executor,
            )
            group_specs = [("orders", i) for i in range(4)]
            self._install_fake_groups(writer, groups=group_specs)

            sleep_seconds = 0.1
            barrier = threading.Barrier(len(group_specs))

            def fake_reserve_offsets(*args, **kwargs) -> types.SimpleNamespace:
                barrier.wait(timeout=5)
                time.sleep(sleep_seconds)
                return types.SimpleNamespace(
                    append_id="append",
                    start_offset=1,
                    end_offset=1,
                    msg_count=1,
                    to_index_entry=lambda: object(),
                )

            writer._reserve_offsets = fake_reserve_offsets  # type: ignore[attr-defined]
            writer._put_index_entry = lambda *args, **kwargs: "index"  # type: ignore[attr-defined]
            writer._clear_pending_if_matches = lambda *args, **kwargs: None  # type: ignore[attr-defined]

            started = time.monotonic()
            outcomes = writer.append_shared(
                [
                    SharedAppendGroup(topic=t, partition=p, payloads=[b"a"])
                    for t, p in group_specs
                ]
            )
            elapsed = time.monotonic() - started

            self.assertEqual(4, len(outcomes))
            self.assertTrue(all(isinstance(o, AppendResult) for o in outcomes))
            sequential = sleep_seconds * len(group_specs)
            self.assertLess(
                elapsed,
                sequential * 0.8,
                f"expected parallel commits (<{sequential * 0.8:.3f}s), got {elapsed:.3f}s",
            )

            snapshot = _snapshot(metrics)
            self.assertEqual(
                4,
                snapshot["writer"]["stage_duration_seconds"]["reserve_offsets:success"][
                    "count"
                ],
            )
            self.assertEqual(
                4,
                snapshot["writer"]["stage_duration_seconds"]["clear_pending:success"][
                    "count"
                ],
            )
            self.assertEqual(
                1,
                snapshot["writer"]["batch_oxia_write_duration_seconds"]["success"][
                    "count"
                ],
            )
        finally:
            executor.shutdown(wait=True)

    def test_parallel_metadata_preserves_output_order_on_partial_failure(self) -> None:
        executor = ThreadPoolExecutor(max_workers=3, thread_name_prefix="test-metadata")
        try:
            writer = self._make_writer(metadata_parallelism=3, executor=executor)
            group_specs = [("orders", 0), ("orders", 1), ("orders", 2)]
            self._install_fake_groups(writer, groups=group_specs)

            def fake_reserve_offsets(tp, *args, **kwargs) -> types.SimpleNamespace:
                if tp.partition == 1:
                    raise RuntimeError("boom")
                return types.SimpleNamespace(
                    append_id=f"append-{tp.partition}",
                    start_offset=1,
                    end_offset=1,
                    msg_count=1,
                    to_index_entry=lambda: object(),
                )

            writer._reserve_offsets = fake_reserve_offsets  # type: ignore[attr-defined]
            writer._put_index_entry = lambda *args, **kwargs: "index"  # type: ignore[attr-defined]
            writer._clear_pending_if_matches = lambda *args, **kwargs: None  # type: ignore[attr-defined]

            outcomes = writer.append_shared(
                [
                    SharedAppendGroup(topic=t, partition=p, payloads=[b"a"])
                    for t, p in group_specs
                ]
            )

            self.assertEqual(3, len(outcomes))
            self.assertIsInstance(outcomes[0], AppendResult)
            self.assertIsInstance(outcomes[1], Exception)
            self.assertIsInstance(outcomes[2], AppendResult)
            self.assertEqual(0, outcomes[0].partition)  # type: ignore[union-attr]
            self.assertEqual(2, outcomes[2].partition)  # type: ignore[union-attr]
        finally:
            executor.shutdown(wait=True)

    def test_duplicate_topic_partition_rejected_before_scheduling(self) -> None:
        scheduled: list[str] = []
        executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="test-metadata")

        original_submit = executor.submit

        def tracking_submit(fn, *args, **kwargs):
            scheduled.append(fn.__name__)
            return original_submit(fn, *args, **kwargs)

        executor.submit = tracking_submit  # type: ignore[assignment]

        try:
            writer = self._make_writer(metadata_parallelism=2, executor=executor)
            writer._reserve_offsets = lambda *args, **kwargs: types.SimpleNamespace(  # type: ignore[attr-defined]
                append_id="append",
                start_offset=1,
                end_offset=1,
                msg_count=1,
                to_index_entry=lambda: object(),
            )
            writer._put_index_entry = lambda *args, **kwargs: "index"  # type: ignore[attr-defined]
            writer._clear_pending_if_matches = lambda *args, **kwargs: None  # type: ignore[attr-defined]

            with self.assertRaises(ValueError):
                writer.append_shared(
                    [
                        SharedAppendGroup(topic="orders", partition=0, payloads=[b"a"]),
                        SharedAppendGroup(topic="orders", partition=0, payloads=[b"b"]),
                    ]
                )
            self.assertEqual([], scheduled)
        finally:
            executor.shutdown(wait=True)

    def test_metrics_snapshot_reports_metadata_parallelism(self) -> None:
        metrics = LeaderlessLogMetrics()
        metrics.configure_writer_metadata_parallelism(16)
        snapshot = _snapshot(metrics)
        self.assertEqual(16, snapshot["writer"]["metadata_parallelism"])
        prometheus = metrics.render_prometheus().decode("utf-8")
        self.assertIn("leaderless_log_writer_metadata_parallelism 16", prometheus)


if __name__ == "__main__":
    unittest.main()
