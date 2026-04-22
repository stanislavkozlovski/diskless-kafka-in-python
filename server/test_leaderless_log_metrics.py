from __future__ import annotations

import json
import sys
import threading
import time
import unittest
from unittest import mock
from pathlib import Path

SERVER = Path(__file__).resolve().parent
ROOT = SERVER.parent

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import oxia

from server.leaderless_log_common import (
    ControlRecord,
    EntryType,
    LogState,
    TopicPartition,
    WalIndexEntry,
)
from server.leaderless_log_compactor import (
    LeaderlessLogCompactor,
    PendingCompaction,
    S3BlobStore,
    CompactionState,
)
from server.leaderless_log_metrics import LeaderlessLogMetrics
from server.leaderless_log_reader import LeaderlessLogReader, S3BlobReader
from server import leaderless_log_writer as leaderless_log_writer_module
from server.leaderless_log_writer import LeaderlessLogWriter, S3WalBlobStore
from server.s3_billing import (
    S3BucketUsageRefreshResult,
    S3BucketUsageRefresher,
    scan_bucket_prefix_usage,
)


def _snapshot(metrics: LeaderlessLogMetrics) -> dict[str, object]:
    return json.loads(metrics.render_latest().decode("utf-8"))


def _prometheus(metrics: LeaderlessLogMetrics) -> str:
    return metrics.render_prometheus().decode("utf-8")


class _FakeVersion:
    def __init__(self, value: int) -> None:
        self._value = value

    def version_id(self) -> int:
        return self._value


class _RecordingOxiaClient:
    def __init__(
        self,
        *,
        values: dict[str, bytes] | None = None,
        range_scan_values: list[tuple[str, bytes, _FakeVersion]] | None = None,
    ) -> None:
        self._values = values or {}
        self._range_scan_values = range_scan_values or []

    def get(self, key: str, **kwargs: object) -> tuple[str, bytes, _FakeVersion]:
        if key not in self._values:
            raise oxia.ex.KeyNotFound(key)
        return key, self._values[key], _FakeVersion(1)

    def put(self, key: str, value: bytes, **kwargs: object) -> tuple[str, _FakeVersion]:
        self._values[key] = value
        return key, _FakeVersion(2)

    def range_scan(
        self,
        start_key: str,
        end_key: str,
        **kwargs: object,
    ) -> list[tuple[str, bytes, _FakeVersion]]:
        return list(self._range_scan_values)

    def delete_range(self, start_key: str, end_key: str, **kwargs: object) -> None:
        return None


class _FakeS3Body:
    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    def read(self) -> bytes:
        return self._payload

    def close(self) -> None:
        return None


class _RecordingS3Client:
    def __init__(
        self,
        *,
        list_pages: list[dict[str, object]] | None = None,
        list_error: Exception | None = None,
    ) -> None:
        self._list_pages = list_pages or [{"Contents": [], "IsTruncated": False}]
        self._list_error = list_error
        self.list_calls: list[dict[str, object]] = []

    def put_object(self, **kwargs: object) -> None:
        return None

    def get_object(self, **kwargs: object) -> dict[str, object]:
        return {"Body": _FakeS3Body(b"payload")}

    def list_objects_v2(self, **kwargs: object) -> dict[str, object]:
        self.list_calls.append(dict(kwargs))
        if self._list_error is not None:
            raise self._list_error
        if not self._list_pages:
            return {"Contents": [], "IsTruncated": False}
        return self._list_pages.pop(0)


class S3MetricsTest(unittest.TestCase):
    def test_s3_bucket_usage_scan_handles_pagination(self) -> None:
        client = _RecordingS3Client(
            list_pages=[
                {
                    "Contents": [
                        {"Key": "llog/a", "Size": 3},
                        {"Key": "llog/b", "Size": 5},
                    ],
                    "IsTruncated": True,
                    "NextContinuationToken": "page-2",
                },
                {
                    "Contents": [
                        {"Key": "llog/c", "Size": 7},
                    ],
                    "IsTruncated": False,
                },
            ]
        )

        snapshot = scan_bucket_prefix_usage(client, bucket="bucket", prefix="llog")

        self.assertEqual(3, snapshot.object_count)
        self.assertEqual(15, snapshot.stored_bytes)
        self.assertAlmostEqual(15 / 1_000_000_000, snapshot.stored_gb)
        self.assertEqual(
            [
                {"Bucket": "bucket", "Prefix": "llog/"},
                {
                    "Bucket": "bucket",
                    "Prefix": "llog/",
                    "ContinuationToken": "page-2",
                },
            ],
            client.list_calls,
        )

    def test_s3_writer_store_records_put_metric(self) -> None:
        metrics = LeaderlessLogMetrics()
        store = S3WalBlobStore(bucket="bucket", client=_RecordingS3Client(), metrics=metrics)

        uri = store.put_bytes("llog/wal-shared/blob", b"abc")

        self.assertEqual("s3://bucket/llog/wal-shared/blob", uri)
        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["s3"]["operations"]["put"]["success"])
        self.assertEqual(1, snapshot["s3"]["put_request_count"])
        self.assertEqual(3, snapshot["s3"]["put_uploaded_bytes"])

    def test_s3_writer_store_exposes_last_put_trace(self) -> None:
        metrics = LeaderlessLogMetrics()
        store = S3WalBlobStore(bucket="bucket", client=_RecordingS3Client(), metrics=metrics)
        before = {
            "sampled_at_ms": 1000,
            "memory_dirty_bytes": 4096,
            "memory_writeback_bytes": 0,
            "vmstat_nr_dirty": 1,
        }
        after = {
            "sampled_at_ms": 1200,
            "memory_dirty_bytes": 8192,
            "memory_writeback_bytes": 4096,
            "vmstat_nr_dirty": 2,
        }

        with mock.patch.object(
            leaderless_log_writer_module,
            "_capture_linux_writeback_snapshot",
            side_effect=[before, after],
        ):
            store.put_bytes("llog/wal-shared/blob", b"abc")

        trace = store.consume_last_put_trace()
        self.assertIsNotNone(trace)
        self.assertEqual("llog/wal-shared/blob", trace["key"])
        self.assertEqual(3, trace["size_bytes"])
        self.assertEqual("success", trace["result"])
        self.assertEqual(before, trace["system_before"])
        self.assertEqual(after, trace["system_after"])
        self.assertIsNone(store.consume_last_put_trace())

    def test_s3_reader_records_get_and_range_get_metrics(self) -> None:
        metrics = LeaderlessLogMetrics()
        reader = S3BlobReader(client=_RecordingS3Client(), metrics=metrics)

        self.assertEqual(b"payload", reader.get_bytes("s3://bucket/blob"))
        self.assertEqual(b"payload", reader.get_range("s3://bucket/blob", 4, 8))

        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["s3"]["operations"]["get"]["success"])
        self.assertEqual(1, snapshot["s3"]["operations"]["range_get"]["success"])

    def test_prometheus_render_exposes_s3_metrics(self) -> None:
        metrics = LeaderlessLogMetrics()
        store = S3WalBlobStore(bucket="bucket", client=_RecordingS3Client(), metrics=metrics)

        store.put_bytes("llog/wal-shared/blob", b"abc")

        rendered = _prometheus(metrics)
        self.assertIn(
            'leaderless_log_s3_operations_total{operation="put",result="success"} 1',
            rendered,
        )
        self.assertIn(
            "leaderless_log_s3_put_requests_total 1",
            rendered,
        )
        self.assertIn(
            "leaderless_log_s3_put_uploaded_bytes_total 3",
            rendered,
        )
        self.assertIn(
            'leaderless_log_s3_operation_duration_seconds_count{operation="put",result="success"} 1',
            rendered,
        )

    def test_compactor_s3_store_records_get_and_range_get_metrics(self) -> None:
        metrics = LeaderlessLogMetrics()
        store = S3BlobStore(bucket="bucket", client=_RecordingS3Client(), metrics=metrics)

        self.assertEqual(b"payload", store.get_bytes("s3://bucket/blob"))
        self.assertEqual(b"payload", store.get_range("s3://bucket/blob", 0, 3))

        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["s3"]["operations"]["get"]["success"])
        self.assertEqual(1, snapshot["s3"]["operations"]["range_get"]["success"])

    def test_s3_billing_snapshot_and_prometheus(self) -> None:
        metrics = LeaderlessLogMetrics()
        metrics.observe_s3_operation(operation="put", result="success", duration_seconds=0.01)
        metrics.observe_s3_operation(operation="list", result="success", duration_seconds=0.02)
        metrics.observe_s3_operation(operation="get", result="success", duration_seconds=0.03)
        metrics.observe_s3_operation(
            operation="range_get",
            result="success",
            duration_seconds=0.04,
        )
        metrics.observe_s3_bucket_usage_refresh(
            refreshed_at_ms=1234,
            success=True,
            object_count=4,
            stored_bytes=2_000_000_000,
        )

        snapshot = _snapshot(metrics)
        billing = snapshot["s3"]["billing"]
        self.assertEqual(
            "aws-s3-standard-us-east-1-2026-04-12",
            billing["pricing_model"],
        )
        self.assertEqual(4, billing["bucket_object_count"])
        self.assertEqual(2_000_000_000, billing["bucket_stored_bytes"])
        self.assertEqual(2.0, billing["bucket_stored_gb"])
        self.assertAlmostEqual(0.046, billing["estimated_monthly_storage_cost_usd"])
        self.assertAlmostEqual(0.0000108, billing["estimated_request_cost_usd"])

        rendered = _prometheus(metrics)
        self.assertIn("leaderless_log_s3_bucket_stored_bytes 2000000000", rendered)
        self.assertIn("leaderless_log_s3_bucket_objects 4", rendered)
        self.assertIn(
            "leaderless_log_s3_estimated_monthly_storage_cost_usd",
            rendered,
        )
        self.assertIn(
            "leaderless_log_s3_estimated_request_cost_usd_total",
            rendered,
        )

    def test_s3_bucket_usage_refresher_records_list_errors_and_preserves_last_good_snapshot(self) -> None:
        metrics = LeaderlessLogMetrics()
        metrics.observe_s3_bucket_usage_refresh(
            refreshed_at_ms=1000,
            success=True,
            object_count=3,
            stored_bytes=99,
        )
        refresher = S3BucketUsageRefresher(
            client=_RecordingS3Client(list_error=RuntimeError("list failed")),
            bucket="bucket",
            prefix="llog",
            result_callback=lambda result: metrics.observe_s3_bucket_usage_refresh(
                refreshed_at_ms=result.refreshed_at_ms or 0,
                success=bool(result.success),
                object_count=None if result.snapshot is None else result.snapshot.object_count,
                stored_bytes=None if result.snapshot is None else result.snapshot.stored_bytes,
                error=result.error,
            ),
            operation_observer=lambda operation, result, duration_seconds: metrics.observe_s3_operation(
                operation=operation,
                result=result,
                duration_seconds=duration_seconds,
            ),
        )

        result = refresher.refresh_now()

        self.assertTrue(result.refreshed)
        self.assertFalse(result.success)
        snapshot = _snapshot(metrics)
        self.assertFalse(snapshot["s3"]["billing"]["bucket_usage_scan_success"])
        self.assertEqual("list failed", snapshot["s3"]["billing"]["bucket_usage_scan_error"])
        self.assertEqual(99, snapshot["s3"]["billing"]["bucket_stored_bytes"])
        self.assertEqual(1, snapshot["s3"]["operations"]["list"]["error"])
        rendered = _prometheus(metrics)
        self.assertIn("leaderless_log_s3_bucket_usage_refresh_failures_total 1", rendered)

    def test_s3_bucket_usage_refresher_schedule_refresh_if_stale_runs_in_background(self) -> None:
        callback_results: list[S3BucketUsageRefreshResult] = []
        callback_done = threading.Event()

        class _BlockingS3Client:
            def __init__(self) -> None:
                self.calls = 0
                self.started = threading.Event()
                self.release = threading.Event()

            def list_objects_v2(self, **kwargs: object) -> dict[str, object]:
                self.calls += 1
                self.started.set()
                self.release.wait(timeout=1.0)
                return {
                    "Contents": [{"Key": "llog/a", "Size": 3}],
                    "IsTruncated": False,
                }

        client = _BlockingS3Client()
        def record_result(result: S3BucketUsageRefreshResult) -> None:
            callback_results.append(result)
            callback_done.set()

        refresher = S3BucketUsageRefresher(
            client=client,
            bucket="bucket",
            prefix="llog",
            result_callback=record_result,
        )

        started = time.perf_counter()
        scheduled = refresher.schedule_refresh_if_stale()
        elapsed = time.perf_counter() - started

        self.assertTrue(scheduled)
        self.assertLess(elapsed, 0.2)
        self.assertTrue(client.started.wait(timeout=0.5))
        self.assertEqual(1, client.calls)
        self.assertEqual([], callback_results)

        client.release.set()
        self.assertTrue(callback_done.wait(timeout=1.0))
        completed_result = callback_results[0]
        self.assertTrue(completed_result.refreshed)
        self.assertTrue(completed_result.success)
        self.assertIsNotNone(completed_result.snapshot)
        self.assertEqual(1, completed_result.snapshot.object_count)
        self.assertEqual(3, completed_result.snapshot.stored_bytes)

    def test_s3_bucket_usage_refresher_schedule_refresh_if_stale_deduplicates_inflight_refresh(self) -> None:
        callback_done = threading.Event()

        class _BlockingS3Client:
            def __init__(self) -> None:
                self.calls = 0
                self.started = threading.Event()
                self.release = threading.Event()

            def list_objects_v2(self, **kwargs: object) -> dict[str, object]:
                self.calls += 1
                self.started.set()
                self.release.wait(timeout=1.0)
                return {"Contents": [], "IsTruncated": False}

        client = _BlockingS3Client()
        refresher = S3BucketUsageRefresher(
            client=client,
            bucket="bucket",
            prefix="llog",
            result_callback=lambda result: callback_done.set(),
        )

        self.assertTrue(refresher.schedule_refresh_if_stale())
        self.assertTrue(client.started.wait(timeout=0.5))
        self.assertFalse(refresher.schedule_refresh_if_stale())
        time.sleep(0.05)
        self.assertEqual(1, client.calls)

        client.release.set()
        self.assertTrue(callback_done.wait(timeout=1.0))


class OxiaMetricsTest(unittest.TestCase):
    def test_writer_records_get_put_and_cas_metrics(self) -> None:
        metrics = LeaderlessLogMetrics()
        writer = object.__new__(LeaderlessLogWriter)
        writer._metrics = metrics  # type: ignore[attr-defined]
        writer._root_prefix = "llog"  # type: ignore[attr-defined]
        tp = TopicPartition(topic="orders", partition=0)
        control_key = writer._paths(tp).control_key
        writer._client = _RecordingOxiaClient(  # type: ignore[attr-defined]
            values={
                control_key: json.dumps(
                    ControlRecord(
                        log_state=LogState.OPEN,
                        sequence_counter=1,
                        pending=None,
                    ).to_dict()
                ).encode("utf-8")
            }
        )

        writer._create_if_missing(control_key + "/seed", {"ok": True}, tp)
        writer._get_control(tp)
        writer._put_control(
            tp,
            ControlRecord(log_state=LogState.OPEN, sequence_counter=2, pending=None),
            expected_version_id=1,
        )

        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["oxia"]["operations"]["put"]["success"])
        self.assertEqual(1, snapshot["oxia"]["operations"]["get"]["success"])
        self.assertEqual(1, snapshot["oxia"]["operations"]["cas"]["success"])
        self.assertEqual(1, snapshot["oxia"]["meta_control_reads"])
        self.assertEqual(1, snapshot["oxia"]["meta_control_cas_attempts"])
        self.assertEqual(1, snapshot["oxia"]["meta_control_cas_successes"])

    def test_reader_records_range_scan_metric(self) -> None:
        metrics = LeaderlessLogMetrics()
        reader = object.__new__(LeaderlessLogReader)
        reader._metrics = metrics  # type: ignore[attr-defined]
        reader._root_prefix = "llog"  # type: ignore[attr-defined]
        tp = TopicPartition(topic="orders", partition=0)
        index_key = reader._paths(tp).index_key(2)
        entry = WalIndexEntry(
            entry_type=EntryType.WAL,
            msg_count=2,
            data_key="s3://bucket/blob",
            encoding="bytes-batch-v1",
            created_at_ms=123,
        )
        reader._client = _RecordingOxiaClient(  # type: ignore[attr-defined]
            range_scan_values=[
                (index_key, json.dumps(entry.to_dict()).encode("utf-8"), _FakeVersion(1))
            ]
        )

        entries = list(reader._iter_index_entries(tp, 1, 10))

        self.assertEqual(1, len(entries))
        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["oxia"]["operations"]["range_scan"]["success"])

    def test_compactor_records_delete_range_metric(self) -> None:
        metrics = LeaderlessLogMetrics()
        compactor = object.__new__(LeaderlessLogCompactor)
        compactor._metrics = metrics  # type: ignore[attr-defined]
        compactor._root_prefix = "llog"  # type: ignore[attr-defined]
        compactor._client = _RecordingOxiaClient()  # type: ignore[attr-defined]
        tp = TopicPartition(topic="orders", partition=0)
        pending = PendingCompaction(
            compaction_id="compaction-1",
            state=CompactionState.DELETING_OLD,
            start_offset=1,
            end_offset=4,
            msg_count=4,
            data_key="s3://bucket/blob",
            encoding="bytes-batch-v1",
            created_at_ms=123,
        )

        compactor._delete_old_entries(tp, pending)

        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["oxia"]["operations"]["delete_range"]["success"])

    def test_prometheus_render_exposes_oxia_metrics(self) -> None:
        metrics = LeaderlessLogMetrics()
        metrics.configure_broker(
            broker_id="broker-000",
            host="127.0.0.1",
            port=19081,
            request_queue_size=5,
        )
        metrics.observe_oxia_operation(operation="get", result="success", duration_seconds=0.02)
        metrics.observe_batch_queue_wait(0.1)
        metrics.observe_batch_commit_queue_wait(0.12)
        metrics.observe_http_request_stage(
            stage="append_shared",
            result="success",
            duration_seconds=0.03,
        )
        metrics.observe_http_connection_accepted()
        metrics.observe_http_transport_error(
            stage="parse_request",
            error_kind="rejected",
            error_type="ParseRequestRejected",
        )
        metrics.observe_http_connection_closed(duration_seconds=0.2)
        metrics.observe_batch_append_stage(
            stage="future_wait",
            duration_seconds=0.04,
        )
        metrics.observe_batch_enqueue(group_count=2, payload_bytes=7)
        metrics.observe_batch_seal_to_flush_start(0.08)
        metrics.observe_partition_initialization(
            result="cached",
            duration_seconds=0.01,
            lock_wait_seconds=0.002,
        )
        metrics.set_batch_depth_snapshot(
            queued_payload_bytes_current=3,
            inflight_flush_bytes_current=5,
            waiters_current=2,
            pending_batches_current=2,
            sealed_batches_current=1,
            oldest_pending_started_monotonic=time.monotonic() - 0.5,
            uploading_bytes_current=1,
            uploaded_commit_queue_bytes_current=2,
            committing_bytes_current=2,
        )
        metrics.inc_inflight_requests()

        snapshot = _snapshot(metrics)
        self.assertEqual(
            1,
            snapshot["http"]["request_stage_duration_seconds"][
                "append_shared:success"
            ]["count"],
        )
        self.assertEqual(5, snapshot["broker"]["http_request_queue_size"])
        self.assertEqual(1, snapshot["http"]["connections_accepted_total"])
        self.assertEqual(1, snapshot["http"]["connections_closed_total"])
        self.assertEqual(
            1,
            snapshot["http"]["transport_errors_total"][
                "parse_request:rejected:ParseRequestRejected"
            ],
        )
        self.assertEqual(
            1,
            snapshot["batching"]["append_stage_duration_seconds"]["future_wait"]["count"],
        )
        self.assertEqual(7, snapshot["batching"]["append_payload_bytes_enqueued_total"])
        self.assertEqual(3, snapshot["batching"]["queued_payload_bytes_current"])
        self.assertEqual(5, snapshot["batching"]["inflight_flush_bytes_current"])
        self.assertEqual(1, snapshot["batching"]["uploading_bytes_current"])
        self.assertEqual(2, snapshot["batching"]["uploaded_commit_queue_bytes_current"])
        self.assertEqual(2, snapshot["batching"]["committing_bytes_current"])
        self.assertEqual(2, snapshot["batching"]["pending_batches_current"])
        self.assertEqual(1, snapshot["batching"]["sealed_batches_current"])
        self.assertGreaterEqual(snapshot["batching"]["oldest_pending_batch_age_seconds"], 0.4)
        self.assertEqual(1, snapshot["batching"]["seal_to_flush_start_seconds"]["count"])
        self.assertEqual(1, snapshot["batching"]["batch_commit_queue_wait_seconds"]["count"])
        self.assertEqual(
            1,
            snapshot["batching"]["partition_initialize_duration_seconds"]["cached"]["count"],
        )
        self.assertEqual(
            1,
            snapshot["batching"]["partition_initialize_lock_wait_seconds"]["cached"]["count"],
        )
        rendered = _prometheus(metrics)
        self.assertIn("leaderless_log_inflight_requests 1", rendered)
        self.assertIn("leaderless_log_http_connections_current 0", rendered)
        self.assertIn("leaderless_log_http_connections_peak 1", rendered)
        self.assertIn("leaderless_log_http_request_queue_size 5", rendered)
        self.assertIn(
            'leaderless_log_http_transport_errors_total{stage="parse_request",error_kind="rejected",error_type="ParseRequestRejected"} 1',
            rendered,
        )
        self.assertIn("leaderless_log_batch_waiters_current 2", rendered)
        self.assertIn(
            "leaderless_log_batch_append_payload_bytes_enqueued_total 7",
            rendered,
        )
        self.assertIn("leaderless_log_batch_queued_payload_bytes_current 3", rendered)
        self.assertIn("leaderless_log_batch_inflight_flush_bytes_current 5", rendered)
        self.assertIn("leaderless_log_batch_uploading_bytes_current 1", rendered)
        self.assertIn("leaderless_log_batch_uploaded_commit_queue_bytes_current 2", rendered)
        self.assertIn("leaderless_log_batch_committing_bytes_current 2", rendered)
        self.assertIn("leaderless_log_batch_pending_batches_current 2", rendered)
        self.assertIn("leaderless_log_batch_sealed_batches_current 1", rendered)
        self.assertIn("leaderless_log_batch_queue_wait_seconds_count 1", rendered)
        self.assertIn("leaderless_log_batch_commit_queue_wait_seconds_count 1", rendered)
        self.assertIn("leaderless_log_batch_seal_to_flush_start_seconds_count 1", rendered)
        self.assertIn(
            'leaderless_log_request_stage_duration_seconds_count{stage="append_shared",result="success"} 1',
            rendered,
        )
        self.assertIn(
            'leaderless_log_batch_append_stage_duration_seconds_count{stage="future_wait"} 1',
            rendered,
        )
        self.assertIn(
            'leaderless_log_partition_initialize_duration_seconds_count{result="cached"} 1',
            rendered,
        )
        self.assertIn(
            'leaderless_log_partition_initialize_lock_wait_seconds_count{result="cached"} 1',
            rendered,
        )
        self.assertIn(
            'leaderless_log_oxia_operations_total{operation="get",result="success"} 1',
            rendered,
        )
        self.assertIn(
            'leaderless_log_oxia_operation_duration_seconds_count{operation="get",result="success"} 1',
            rendered,
        )

    def test_consume_blob_cache_peak_bytes_uses_byte_buckets(self) -> None:
        metrics = LeaderlessLogMetrics()

        metrics.observe_consume_blob_fetches(
            blob_cache_hits=1,
            blob_cache_misses=0,
            full_object_gets=1,
            range_gets=0,
            request_peak_bytes=4096,
        )

        snapshot = _snapshot(metrics)
        histogram = snapshot["http"]["consume_blob_cache_request_peak_bytes"]
        self.assertEqual(1, histogram["count"])
        self.assertEqual(1, histogram["buckets"]["4096.0"])
        rendered = _prometheus(metrics)
        self.assertIn(
            'leaderless_log_consume_blob_cache_request_peak_bytes_bucket{le="4096.0"} 1',
            rendered,
        )

    def test_writer_and_batch_shape_metrics_render_json_and_prometheus(self) -> None:
        metrics = LeaderlessLogMetrics()
        metrics.observe_batch_flush(
            trigger="time",
            result="success",
            duration_seconds=0.25,
            waiter_count=7,
            group_count=3,
            record_count=11,
            payload_bytes=4096,
        )
        metrics.observe_batch_seal_to_flush_start(0.05)
        metrics.observe_writer_append_shared(
            group_count=3,
            record_count=11,
            payload_bytes=4096,
        )
        metrics.observe_writer_stage(
            stage="metadata_loop",
            result="success",
            duration_seconds=0.2,
        )
        metrics.observe_writer_batch_oxia_write(
            result="success",
            duration_seconds=0.2,
        )

        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["batching"]["groups_per_flush"]["count"])
        self.assertEqual(1, snapshot["batching"]["waiters_per_flush"]["count"])
        self.assertEqual(1, snapshot["batching"]["seal_to_flush_start_seconds"]["count"])
        self.assertEqual(1, snapshot["writer"]["append_shared_calls"])
        self.assertEqual(3, snapshot["writer"]["append_shared_groups_total"])
        self.assertEqual(11, snapshot["writer"]["append_shared_records_total"])
        self.assertEqual(4096, snapshot["writer"]["append_shared_payload_bytes_total"])
        self.assertEqual(
            1,
            snapshot["writer"]["stage_duration_seconds"]["metadata_loop:success"]["count"],
        )
        self.assertEqual(
            1,
            snapshot["writer"]["batch_oxia_write_duration_seconds"]["success"]["count"],
        )

        rendered = _prometheus(metrics)
        self.assertIn("leaderless_log_batch_groups_per_flush_count 1", rendered)
        self.assertIn("leaderless_log_batch_waiters_per_flush_count 1", rendered)
        self.assertIn("leaderless_log_batch_seal_to_flush_start_seconds_count 1", rendered)
        self.assertIn("leaderless_log_writer_append_shared_calls_total 1", rendered)
        self.assertIn("leaderless_log_writer_append_shared_groups_total 3", rendered)
        self.assertIn(
            'leaderless_log_writer_stage_duration_seconds_count{stage="metadata_loop",result="success"} 1',
            rendered,
        )
        self.assertIn(
            'leaderless_log_writer_batch_oxia_write_duration_seconds_count{result="success"} 1',
            rendered,
        )


class LoadtestMetricsTest(unittest.TestCase):
    def test_loadtest_scenario_renders_json_and_prometheus(self) -> None:
        metrics = LeaderlessLogMetrics()
        metrics.configure_loadtest_scenario(
            run_id="20260412T101500Z-sanity-clustered",
            scenario_name="sanity-clustered",
            duration_seconds=60,
            warmup_seconds=10,
            cooldown_seconds=5,
            broker_count=4,
            http_clients_per_broker=3,
            target_mib_per_sec_per_broker=8.5,
            request_timeout_ms=30_000,
            record_size_bytes=512,
            topic_partitions_per_request=2,
            records_per_topic_partition_per_request=6,
            topic_count=3,
            total_partition_count=12,
            partitions_per_topic=4,
            request_distribution="zipf_skew",
            owner_set_size=2,
            routing_policy="least_inflight",
            request_grouping_policy="owner_set_intersection",
            load_shape_seed=17,
            oxia_mode="clustered",
            oxia_dataserver_count=3,
            oxia_replication_factor=3,
            oxia_initial_shard_count=2,
            batch_max_bytes=1_048_576,
            batch_max_delay_ms=25,
            batch_max_buffer_bytes=8_388_608,
            precreate_partitions=True,
            keep_stack_running=False,
        )

        snapshot = _snapshot(metrics)
        self.assertTrue(snapshot["broker"]["loadtest"]["enabled"])
        self.assertEqual(
            "20260412T101500Z-sanity-clustered",
            snapshot["broker"]["loadtest"]["run_id"],
        )
        self.assertEqual(
            "sanity-clustered",
            snapshot["broker"]["loadtest"]["scenario_name"],
        )
        self.assertEqual(
            "least_inflight",
            snapshot["broker"]["loadtest"]["routing_policy"],
        )
        self.assertEqual(
            12,
            snapshot["broker"]["loadtest"]["values"]["total_http_clients"],
        )
        self.assertEqual(
            17,
            snapshot["broker"]["loadtest"]["values"]["load_shape_seed"],
        )

        rendered = _prometheus(metrics)
        self.assertIn(
            'leaderless_log_loadtest_scenario_info{run_id="20260412T101500Z-sanity-clustered",scenario_name="sanity-clustered",request_distribution="zipf_skew",routing_policy="least_inflight",request_grouping_policy="owner_set_intersection",oxia_mode="clustered",precreate_partitions="true",keep_stack_running="false"} 1',
            rendered,
        )
        self.assertIn(
            'leaderless_log_loadtest_phase_duration_seconds{phase="steady"} 60',
            rendered,
        )
        self.assertIn("leaderless_log_loadtest_total_http_clients 12", rendered)
        self.assertIn(
            "leaderless_log_loadtest_target_mib_per_sec_total 34",
            rendered,
        )


class CompactorMetricsTest(unittest.TestCase):
    def test_compaction_native_metrics_render_json_and_prometheus(self) -> None:
        metrics = LeaderlessLogMetrics(enable_compaction_partition_metrics=True)
        metrics.inc_compaction_inflight()
        metrics.set_compaction_lag(topic="orders", partition=0, lag_offsets=7)
        metrics.set_compaction_lag(topic="orders", partition=1, lag_offsets=4)
        metrics.set_compaction_pending_state(
            topic="orders",
            partition=0,
            state="DELETING_OLD",
            created_at_ms=0,
        )
        metrics.observe_compaction_recovery(kind="pending_compaction")
        metrics.observe_compaction_input_bytes(41)
        metrics.observe_compaction_blob(record_count=3, output_bytes=29)
        metrics.observe_compaction_candidate(
            entry_count=2,
            record_count=3,
            span_offsets=3,
        )
        metrics.observe_compaction_stage(
            stage="delete_old",
            result="success",
            duration_seconds=0.01,
        )
        metrics.observe_compaction_index_keys_deleted(1)
        metrics.observe_compaction_run(result="success", duration_seconds=0.02)
        metrics.dec_compaction_inflight()

        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["compaction"]["runs_total"]["success"])
        self.assertEqual(0, snapshot["compaction"]["inflight"])
        self.assertEqual(7, snapshot["compaction"]["lag_offsets"]["orders:0"])
        self.assertEqual(4, snapshot["compaction"]["lag_offsets"]["orders:1"])
        self.assertEqual(5.5, snapshot["compaction"]["avg_lag_offsets"])
        self.assertEqual(7, snapshot["compaction"]["max_lag_offsets"])
        self.assertEqual(1, snapshot["compaction"]["pending_current"]["DELETING_OLD"])
        self.assertEqual(
            1,
            snapshot["compaction"]["recoveries_total"]["pending_compaction"],
        )
        self.assertEqual(3, snapshot["compaction"]["compacted_records_total"])
        self.assertEqual(41, snapshot["compaction"]["input_bytes_total"])
        self.assertEqual(29, snapshot["compaction"]["output_bytes_total"])
        self.assertEqual(1, snapshot["compaction"]["index_keys_deleted_total"])

        rendered = _prometheus(metrics)
        self.assertIn(
            'leaderless_log_compaction_runs_total{result="success"} 1',
            rendered,
        )
        self.assertIn(
            'leaderless_log_compaction_lag_offsets{topic="orders",partition="0"} 7',
            rendered,
        )
        self.assertIn(
            'leaderless_log_compaction_lag_offsets{topic="orders",partition="1"} 4',
            rendered,
        )
        self.assertIn("leaderless_log_compaction_avg_lag_offsets 5.5", rendered)
        self.assertIn(
            'leaderless_log_compaction_pending_current{state="DELETING_OLD"} 1',
            rendered,
        )
        self.assertIn(
            'leaderless_log_compaction_recoveries_total{kind="pending_compaction"} 1',
            rendered,
        )
        self.assertIn("leaderless_log_compaction_duration_seconds_count", rendered)
        self.assertIn(
            'leaderless_log_compaction_stage_duration_seconds_count{stage="delete_old",result="success"} 1',
            rendered,
        )
        self.assertIn("leaderless_log_compaction_candidate_entries_count 1", rendered)
        self.assertIn("leaderless_log_compaction_index_keys_deleted_total 1", rendered)

    def test_no_candidate_clears_prior_degraded_status(self) -> None:
        metrics = LeaderlessLogMetrics()
        for _ in range(3):
            metrics.observe_compactor_attempt(
                result="error",
                duration_seconds=0.01,
                claim_attempted=True,
                claim_acquired=False,
            )

        self.assertEqual("degraded", _snapshot(metrics)["compactor"]["status"])

        metrics.observe_compactor_attempt(
            result="no_candidate",
            duration_seconds=0.01,
            claim_attempted=True,
            claim_acquired=True,
        )

        snapshot = _snapshot(metrics)
        self.assertEqual("ok", snapshot["compactor"]["status"])
        self.assertEqual(0, snapshot["compactor"]["consecutive_error_count"])


if __name__ == "__main__":
    unittest.main()
