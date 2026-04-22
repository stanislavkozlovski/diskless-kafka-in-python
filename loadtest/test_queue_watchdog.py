from __future__ import annotations

import unittest

from loadtest.queue_watchdog import (
    TraceIntervalSummary,
    WatchdogConfig,
    _classify_cause,
    _compute_broker_interval,
    _evaluate_interval,
    _parse_broker_metrics,
)


def _hist(count: int, total: float) -> dict[str, object]:
    return {
        "count": count,
        "total": total,
        "buckets": {},
    }


def _broker_metrics(
    *,
    append_payload_bytes_enqueued_total: int,
    queued_payload_bytes_current: int,
    oldest_pending_batch_age_seconds: float,
    pending_batches_current: int,
    sealed_batches_current: int,
    backpressure_rejections: int,
    batch_bytes_per_flush_total: int,
    batch_flush_count: int,
    append_shared_count: int,
    append_shared_total: float,
    request_total_count: int,
    request_total_total: float,
    batch_flush_duration_count: int,
    batch_flush_duration_total: float,
    batch_queue_wait_count: int,
    batch_queue_wait_total: float,
    metadata_loop_count: int,
    metadata_loop_total: float,
    write_shared_wal_blob_count: int,
    write_shared_wal_blob_total: float,
    encode_shared_blob_count: int,
    encode_shared_blob_total: float,
) -> dict[str, object]:
    return {
        "http": {
            "request_payload_bytes_accepted": append_payload_bytes_enqueued_total,
            "connections_current": 4,
            "inflight_requests": 8,
            "request_stage_duration_seconds": {
                "append_shared:success": _hist(append_shared_count, append_shared_total),
                "request_total:success": _hist(request_total_count, request_total_total),
            },
        },
        "batching": {
            "append_payload_bytes_enqueued_total": append_payload_bytes_enqueued_total,
            "queued_payload_bytes_current": queued_payload_bytes_current,
            "inflight_flush_bytes_current": 16 * 1024 * 1024,
            "pending_batches_current": pending_batches_current,
            "sealed_batches_current": sealed_batches_current,
            "oldest_pending_batch_age_seconds": oldest_pending_batch_age_seconds,
            "waiters_current": 32,
            "bytes_per_flush_total": batch_bytes_per_flush_total,
            "batch_flush_count": batch_flush_count,
            "backpressure_rejections": backpressure_rejections,
            "batch_flush_duration_seconds": _hist(
                batch_flush_duration_count, batch_flush_duration_total
            ),
            "batch_queue_wait_seconds": _hist(
                batch_queue_wait_count, batch_queue_wait_total
            ),
        },
        "writer": {
            "stage_duration_seconds": {
                "metadata_loop:success": _hist(
                    metadata_loop_count, metadata_loop_total
                ),
                "write_shared_wal_blob:success": _hist(
                    write_shared_wal_blob_count, write_shared_wal_blob_total
                ),
                "encode_shared_blob:success": _hist(
                    encode_shared_blob_count, encode_shared_blob_total
                ),
            }
        },
    }


class QueueWatchdogTest(unittest.TestCase):
    def test_compute_interval_derives_rates_and_stage_means(self) -> None:
        previous = _parse_broker_metrics(
            broker_id="broker-000",
            payload=_broker_metrics(
                append_payload_bytes_enqueued_total=0,
                queued_payload_bytes_current=8 * 1024 * 1024,
                oldest_pending_batch_age_seconds=0.5,
                pending_batches_current=1,
                sealed_batches_current=0,
                backpressure_rejections=0,
                batch_bytes_per_flush_total=0,
                batch_flush_count=0,
                append_shared_count=0,
                append_shared_total=0.0,
                request_total_count=0,
                request_total_total=0.0,
                batch_flush_duration_count=0,
                batch_flush_duration_total=0.0,
                batch_queue_wait_count=0,
                batch_queue_wait_total=0.0,
                metadata_loop_count=0,
                metadata_loop_total=0.0,
                write_shared_wal_blob_count=0,
                write_shared_wal_blob_total=0.0,
                encode_shared_blob_count=0,
                encode_shared_blob_total=0.0,
            ),
            collected_at_ms=1_000,
        )
        current = _parse_broker_metrics(
            broker_id="broker-000",
            payload=_broker_metrics(
                append_payload_bytes_enqueued_total=32 * 1024 * 1024,
                queued_payload_bytes_current=24 * 1024 * 1024,
                oldest_pending_batch_age_seconds=2.5,
                pending_batches_current=3,
                sealed_batches_current=2,
                backpressure_rejections=4,
                batch_bytes_per_flush_total=20 * 1024 * 1024,
                batch_flush_count=2,
                append_shared_count=8,
                append_shared_total=4.0,
                request_total_count=8,
                request_total_total=5.6,
                batch_flush_duration_count=2,
                batch_flush_duration_total=1.2,
                batch_queue_wait_count=8,
                batch_queue_wait_total=4.8,
                metadata_loop_count=2,
                metadata_loop_total=0.7,
                write_shared_wal_blob_count=2,
                write_shared_wal_blob_total=0.9,
                encode_shared_blob_count=2,
                encode_shared_blob_total=0.04,
            ),
            collected_at_ms=2_000,
        )

        interval = _compute_broker_interval(
            previous,
            current,
            TraceIntervalSummary(
                flush_count=2,
                waiter_count=8,
                queue_wait_seconds_total=4.0,
                payload_bytes_total=20 * 1024 * 1024,
                tail_cache_publish_seconds_total=0.08,
            ),
        )

        assert interval is not None
        self.assertEqual(16 * 1024 * 1024, interval.queue_delta_bytes)
        self.assertAlmostEqual(32.0, interval.ingest_mib_per_sec)
        self.assertAlmostEqual(20.0, interval.flush_mib_per_sec)
        self.assertAlmostEqual(12.0, interval.service_gap_mib_per_sec)
        self.assertAlmostEqual(500.0, interval.append_shared_mean_ms)
        self.assertAlmostEqual(700.0, interval.request_total_mean_ms)
        self.assertAlmostEqual(600.0, interval.batch_flush_mean_ms)
        self.assertAlmostEqual(600.0, interval.batch_queue_wait_mean_ms)
        self.assertAlmostEqual(350.0, interval.metadata_loop_mean_ms)
        self.assertAlmostEqual(450.0, interval.write_shared_wal_blob_mean_ms)
        self.assertAlmostEqual(20.0, interval.encode_shared_blob_mean_ms)
        self.assertAlmostEqual(40.0, interval.tail_cache_publish_mean_ms)

    def test_evaluate_interval_requires_service_gap_and_queue_signal(self) -> None:
        previous = _parse_broker_metrics(
            broker_id="broker-000",
            payload=_broker_metrics(
                append_payload_bytes_enqueued_total=0,
                queued_payload_bytes_current=8 * 1024 * 1024,
                oldest_pending_batch_age_seconds=0.5,
                pending_batches_current=1,
                sealed_batches_current=0,
                backpressure_rejections=0,
                batch_bytes_per_flush_total=0,
                batch_flush_count=0,
                append_shared_count=0,
                append_shared_total=0.0,
                request_total_count=0,
                request_total_total=0.0,
                batch_flush_duration_count=0,
                batch_flush_duration_total=0.0,
                batch_queue_wait_count=0,
                batch_queue_wait_total=0.0,
                metadata_loop_count=0,
                metadata_loop_total=0.0,
                write_shared_wal_blob_count=0,
                write_shared_wal_blob_total=0.0,
                encode_shared_blob_count=0,
                encode_shared_blob_total=0.0,
            ),
            collected_at_ms=1_000,
        )
        current = _parse_broker_metrics(
            broker_id="broker-000",
            payload=_broker_metrics(
                append_payload_bytes_enqueued_total=32 * 1024 * 1024,
                queued_payload_bytes_current=96 * 1024 * 1024,
                oldest_pending_batch_age_seconds=3.0,
                pending_batches_current=5,
                sealed_batches_current=3,
                backpressure_rejections=1,
                batch_bytes_per_flush_total=20 * 1024 * 1024,
                batch_flush_count=2,
                append_shared_count=8,
                append_shared_total=4.0,
                request_total_count=8,
                request_total_total=5.6,
                batch_flush_duration_count=2,
                batch_flush_duration_total=1.2,
                batch_queue_wait_count=8,
                batch_queue_wait_total=4.8,
                metadata_loop_count=2,
                metadata_loop_total=0.7,
                write_shared_wal_blob_count=2,
                write_shared_wal_blob_total=0.9,
                encode_shared_blob_count=2,
                encode_shared_blob_total=0.04,
            ),
            collected_at_ms=2_000,
        )
        interval = _compute_broker_interval(previous, current, TraceIntervalSummary())
        assert interval is not None

        decision = _evaluate_interval(current, interval, WatchdogConfig())

        self.assertTrue(decision.triggered)
        self.assertIn("service_gap", decision.reasons)
        self.assertIn("queue_bytes", decision.reasons)
        self.assertIn("queue_growth", decision.reasons)
        self.assertIn("oldest_pending_age", decision.reasons)
        self.assertEqual("write_shared_wal_blob", decision.cause)

    def test_classify_cause_returns_mixed_when_no_clear_dominant_stage(self) -> None:
        previous = _parse_broker_metrics(
            broker_id="broker-000",
            payload=_broker_metrics(
                append_payload_bytes_enqueued_total=0,
                queued_payload_bytes_current=0,
                oldest_pending_batch_age_seconds=0.0,
                pending_batches_current=0,
                sealed_batches_current=0,
                backpressure_rejections=0,
                batch_bytes_per_flush_total=0,
                batch_flush_count=0,
                append_shared_count=0,
                append_shared_total=0.0,
                request_total_count=0,
                request_total_total=0.0,
                batch_flush_duration_count=0,
                batch_flush_duration_total=0.0,
                batch_queue_wait_count=0,
                batch_queue_wait_total=0.0,
                metadata_loop_count=0,
                metadata_loop_total=0.0,
                write_shared_wal_blob_count=0,
                write_shared_wal_blob_total=0.0,
                encode_shared_blob_count=0,
                encode_shared_blob_total=0.0,
            ),
            collected_at_ms=1_000,
        )
        current = _parse_broker_metrics(
            broker_id="broker-000",
            payload=_broker_metrics(
                append_payload_bytes_enqueued_total=0,
                queued_payload_bytes_current=0,
                oldest_pending_batch_age_seconds=0.0,
                pending_batches_current=0,
                sealed_batches_current=0,
                backpressure_rejections=0,
                batch_bytes_per_flush_total=0,
                batch_flush_count=0,
                append_shared_count=0,
                append_shared_total=0.0,
                request_total_count=0,
                request_total_total=0.0,
                batch_flush_duration_count=0,
                batch_flush_duration_total=0.0,
                batch_queue_wait_count=0,
                batch_queue_wait_total=0.0,
                metadata_loop_count=2,
                metadata_loop_total=0.5,
                write_shared_wal_blob_count=2,
                write_shared_wal_blob_total=0.48,
                encode_shared_blob_count=2,
                encode_shared_blob_total=0.1,
            ),
            collected_at_ms=2_000,
        )
        interval = _compute_broker_interval(
            previous,
            current,
            TraceIntervalSummary(flush_count=2, tail_cache_publish_seconds_total=0.09),
        )
        assert interval is not None

        self.assertEqual("mixed", _classify_cause(interval))


if __name__ == "__main__":
    unittest.main()
