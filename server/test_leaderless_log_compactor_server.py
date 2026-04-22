from __future__ import annotations

import http.client
import json
import sys
import threading
import unittest
from pathlib import Path

SERVER = Path(__file__).resolve().parent
ROOT = SERVER.parent

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import oxia.ex

from server.leaderless_log_common import TopicPartition
from server.leaderless_log_compactor import CompactorClaim
from server.leaderless_log_compactor_server import (
    CompactorHTTPServer,
    CompactorService,
    CompactorServiceConfig,
    parse_targets,
)
from server.leaderless_log_metrics import LeaderlessLogMetrics


def _snapshot(metrics: LeaderlessLogMetrics) -> dict[str, object]:
    return json.loads(metrics.render_latest().decode("utf-8"))


class _NoOpRefresher:
    def schedule_refresh_if_stale(self) -> bool:
        return False


class _FakeCompactor:
    def __init__(self) -> None:
        self.discovery_result: set[TopicPartition] = set()
        self.pending_status: dict[TopicPartition, dict[str, object]] = {}
        self.compact_outcomes: dict[TopicPartition, object | Exception | None] = {}
        self.claim_busy: set[TopicPartition] = set()
        self.acquire_calls: list[tuple[str, int, str]] = []
        self.compact_calls: list[tuple[str, int, int | None]] = []
        self.released_claims: list[CompactorClaim] = []
        self.closed = False

    def acquire_partition_claim(
        self,
        topic: str,
        partition: int,
        *,
        compactor_id: str,
    ) -> CompactorClaim | None:
        tp = TopicPartition(topic=topic, partition=partition)
        self.acquire_calls.append((topic, partition, compactor_id))
        if tp in self.claim_busy:
            return None
        return CompactorClaim(
            topic=topic,
            partition=partition,
            compactor_id=compactor_id,
            claimed_at_ms=123,
            version_id=7,
        )

    def release_partition_claim(self, claim: CompactorClaim) -> None:
        self.released_claims.append(claim)

    def compact_once(
        self,
        topic: str,
        partition: int,
        *,
        max_offsets: int | None = None,
    ) -> object | None:
        tp = TopicPartition(topic=topic, partition=partition)
        self.compact_calls.append((topic, partition, max_offsets))
        outcome = self.compact_outcomes.get(tp)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def discover_partitions(self) -> set[TopicPartition]:
        return set(self.discovery_result)

    def get_partition_status(self, topic: str, partition: int) -> dict[str, object]:
        tp = TopicPartition(topic=topic, partition=partition)
        return self.pending_status.get(
            tp,
            {"pending_compaction": None},
        )

    def close(self) -> None:
        self.closed = True


class _SessionNotFoundCompactor(_FakeCompactor):
    def acquire_partition_claim(
        self,
        topic: str,
        partition: int,
        *,
        compactor_id: str,
    ) -> CompactorClaim | None:
        del topic, partition, compactor_id
        raise oxia.ex.SessionNotFound()


class ParseTargetsTest(unittest.TestCase):
    def test_parse_targets_accepts_empty(self) -> None:
        self.assertEqual((), parse_targets(""))

    def test_parse_targets_deduplicates_preserving_order(self) -> None:
        targets = parse_targets("orders:0, payments:1,orders:0")

        self.assertEqual(
            (
                TopicPartition(topic="orders", partition=0),
                TopicPartition(topic="payments", partition=1),
            ),
            targets,
        )


class CompactorServiceTest(unittest.TestCase):
    def _service(
        self,
        compactor: _FakeCompactor,
        *,
        targets: tuple[TopicPartition, ...] = (),
        metrics: LeaderlessLogMetrics | None = None,
    ) -> CompactorService:
        return CompactorService(
            CompactorServiceConfig(
                host="127.0.0.1",
                port=8081,
                compactor_id="compactor-1",
                targets=targets,
                workers=1,
                discovery_interval_ms=30_000,
                idle_sleep_ms=1_000,
                error_sleep_ms=2_000,
                idle_jitter_ms=0,
                error_jitter_ms=0,
                max_offsets_per_run=25,
            ),
            lambda: compactor,
            metrics=metrics,
        )

    def test_discovery_merges_new_partitions_into_known_targets(self) -> None:
        compactor = _FakeCompactor()
        compactor.discovery_result = {
            TopicPartition(topic="orders", partition=0),
            TopicPartition(topic="payments", partition=2),
        }
        metrics = LeaderlessLogMetrics()
        service = self._service(
            compactor,
            targets=(TopicPartition(topic="orders", partition=0),),
            metrics=metrics,
        )

        try:
            additions = service.run_discovery_pass()
        finally:
            service.close()

        self.assertEqual({TopicPartition(topic="payments", partition=2)}, additions)
        self.assertEqual(
            {
                TopicPartition(topic="orders", partition=0),
                TopicPartition(topic="payments", partition=2),
            },
            service.known_targets(),
        )
        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["compactor"]["configured_targets"])
        self.assertEqual(1, snapshot["compactor"]["discovered_targets"])
        self.assertEqual(2, snapshot["compactor"]["known_targets"])

    def test_partition_attempt_records_claim_busy_without_compaction(self) -> None:
        compactor = _FakeCompactor()
        tp = TopicPartition(topic="orders", partition=0)
        compactor.claim_busy.add(tp)
        metrics = LeaderlessLogMetrics()
        service = self._service(compactor, metrics=metrics)

        try:
            service._run_partition_attempt(tp)
        finally:
            service.close()

        self.assertEqual([], compactor.compact_calls)
        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["compactor"]["attempts_total"]["claim_busy"])
        self.assertEqual(1, snapshot["compactor"]["claim_busy"])

    def test_partition_attempt_discards_session_not_found_compactor(self) -> None:
        compactor = _SessionNotFoundCompactor()
        tp = TopicPartition(topic="orders", partition=0)
        metrics = LeaderlessLogMetrics()
        service = self._service(compactor, metrics=metrics)

        try:
            service._run_partition_attempt(tp)
        finally:
            service.close()

        self.assertTrue(compactor.closed)
        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["compactor"]["attempts_total"]["error"])

    def test_partition_attempt_marks_recovery_when_pending_compaction_exists(self) -> None:
        compactor = _FakeCompactor()
        tp = TopicPartition(topic="orders", partition=0)
        compactor.pending_status[tp] = {
            "pending_compaction": {"state": "DELETING_OLD"},
        }
        compactor.compact_outcomes[tp] = object()
        metrics = LeaderlessLogMetrics()
        service = self._service(compactor, metrics=metrics)

        try:
            service._run_partition_attempt(tp)
        finally:
            service.close()

        self.assertEqual([("orders", 0, 25)], compactor.compact_calls)
        self.assertEqual(1, len(compactor.released_claims))
        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["compactor"]["attempts_total"]["recovered"])
        self.assertIsNotNone(snapshot["compactor"]["last_success_at_ms"])


class CompactorHttpServerTest(unittest.TestCase):
    def test_health_and_metrics_endpoints_render_compactor_state(self) -> None:
        compactor = _FakeCompactor()
        metrics = LeaderlessLogMetrics()
        service = CompactorService(
            CompactorServiceConfig(
                host="127.0.0.1",
                port=8081,
                compactor_id="compactor-1",
                targets=(TopicPartition(topic="orders", partition=0),),
                workers=1,
                discovery_interval_ms=30_000,
                idle_sleep_ms=1_000,
                error_sleep_ms=2_000,
                idle_jitter_ms=0,
                error_jitter_ms=0,
            ),
            lambda: compactor,
            metrics=metrics,
        )
        server = CompactorHTTPServer(
            ("127.0.0.1", 0),
            service,
            s3_bucket_usage_refresher=_NoOpRefresher(),
            metrics=metrics,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        try:
            port = server.server_address[1]

            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            connection.request("GET", "/health")
            response = connection.getresponse()
            payload = json.loads(response.read().decode("utf-8"))
            connection.close()

            self.assertEqual(200, response.status)
            self.assertEqual("leaderless-log-compactor", payload["service"])
            self.assertEqual("compactor-1", payload["compactor_id"])
            self.assertEqual(1, payload["configured_targets"])

            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            connection.request("GET", "/metrics/prometheus")
            response = connection.getresponse()
            rendered = response.read().decode("utf-8")
            connection.close()

            self.assertEqual(200, response.status)
            self.assertIn("leaderless_log_compactor_known_targets", rendered)
        finally:
            server.shutdown()
            server.server_close()
            service.close()
            thread.join(timeout=2)

    def test_metrics_prometheus_endpoint_refreshes_s3_bucket_usage(self) -> None:
        compactor = _FakeCompactor()
        metrics = LeaderlessLogMetrics()
        service = CompactorService(
            CompactorServiceConfig(
                host="127.0.0.1",
                port=8081,
                compactor_id="compactor-1",
                targets=(),
                workers=1,
                discovery_interval_ms=30_000,
                idle_sleep_ms=1_000,
                error_sleep_ms=2_000,
                idle_jitter_ms=0,
                error_jitter_ms=0,
            ),
            lambda: compactor,
            metrics=metrics,
        )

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
                    object_count=9,
                    stored_bytes=654,
                )
                return True

        refresher = FakeRefresher()
        server = CompactorHTTPServer(
            ("127.0.0.1", 0),
            service,
            s3_bucket_usage_refresher=refresher,
            metrics=metrics,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        try:
            port = server.server_address[1]
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            connection.request("GET", "/metrics/prometheus")
            response = connection.getresponse()
            rendered = response.read().decode("utf-8")
            connection.close()

            self.assertEqual(200, response.status)
            self.assertEqual(1, refresher.calls)
            self.assertIn("leaderless_log_s3_bucket_objects 9", rendered)
            self.assertIn(
                'leaderless_log_s3_operations_total{operation="list",result="success"} 1',
                rendered,
            )
        finally:
            server.shutdown()
            server.server_close()
            service.close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
