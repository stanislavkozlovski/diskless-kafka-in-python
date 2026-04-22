from __future__ import annotations

import json
import unittest

import oxia

from server.leaderless_log_common import (
    CompactionCursorRecord,
    ControlRecord,
    EntryType,
    LogState,
    TopicPartition,
    WalIndexEntry,
)
from server.leaderless_log_compactor import (
    CompactorClaim,
    CompactionCandidate,
    CompactionConflict,
    CompactionResult,
    CompactionState,
    IndexedEntry,
    InconsistentIndexEntry,
    LeaderlessLogCompactor,
    PendingCompaction,
)
from server.leaderless_log_metrics import LeaderlessLogMetrics


def _snapshot(metrics: LeaderlessLogMetrics) -> dict[str, object]:
    return json.loads(metrics.render_latest().decode("utf-8"))


class _FakeVersion:
    def __init__(self, value: int) -> None:
        self._value = value

    def version_id(self) -> int:
        return self._value


class LeaderlessLogCompactorTest(unittest.TestCase):
    def test_pending_compaction_from_dict_accepts_legacy_record(self) -> None:
        pending = PendingCompaction.from_dict(
            {
                "compaction_id": "compaction-1",
                "state": "WRITING_COMPACTED_INDEX",
                "start_offset": 1,
                "end_offset": 6,
                "msg_count": 6,
                "data_key": "s3://bucket/blob",
                "encoding": "bytes-batch-v1",
                "created_at_ms": 123,
            }
        )

        self.assertIsNone(pending.tail_start_offset)
        self.assertIsNone(pending.input_entry_count)

    def test_select_candidate_records_lag_and_shape_metrics(self) -> None:
        metrics = LeaderlessLogMetrics()
        compactor = object.__new__(LeaderlessLogCompactor)
        compactor._metrics = metrics  # type: ignore[attr-defined]
        compactor._root_prefix = "llog"  # type: ignore[attr-defined]
        tp = TopicPartition(topic="orders", partition=0)
        paths = compactor._paths(tp)  # type: ignore[attr-defined]
        entry_one = WalIndexEntry(
            entry_type=EntryType.WAL,
            msg_count=2,
            data_key="s3://bucket/wal-1",
            encoding="bytes-batch-v1",
            created_at_ms=100,
        )
        entry_two = WalIndexEntry(
            entry_type=EntryType.WAL,
            msg_count=3,
            data_key="s3://bucket/wal-2",
            encoding="bytes-batch-v1",
            created_at_ms=101,
        )

        compactor._get_control = lambda _tp: (  # type: ignore[attr-defined]
            ControlRecord(
                log_state=LogState.OPEN,
                sequence_counter=6,
                pending=None,
            ),
            _FakeVersion(1),
        )
        compactor._get_compaction_cursor = lambda _tp: (  # type: ignore[attr-defined]
            CompactionCursorRecord(offset=1),
            _FakeVersion(2),
        )
        compactor._oxia_range_scan = lambda *args, **kwargs: iter(  # type: ignore[attr-defined]
            [
                (
                    paths.index_key(2),
                    json.dumps(entry_one.to_dict()).encode("utf-8"),
                    _FakeVersion(3),
                ),
                (
                    paths.index_key(5),
                    json.dumps(entry_two.to_dict()).encode("utf-8"),
                    _FakeVersion(4),
                ),
            ]
        )

        candidate = compactor._select_candidate(tp, max_offsets=None)  # type: ignore[attr-defined]

        self.assertIsNotNone(candidate)
        self.assertEqual(5, candidate.msg_count)
        snapshot = _snapshot(metrics)
        self.assertEqual(5, snapshot["compaction"]["lag_offsets"]["orders:0"])
        self.assertEqual(5.0, snapshot["compaction"]["avg_lag_offsets"])
        self.assertEqual(1, snapshot["compaction"]["candidate_entries"]["count"])
        self.assertEqual(1, snapshot["compaction"]["candidate_records"]["count"])
        self.assertEqual(1, snapshot["compaction"]["candidate_span_offsets"]["count"])

    def test_build_compacted_blob_records_input_and_output_volume(self) -> None:
        metrics = LeaderlessLogMetrics()
        compactor = object.__new__(LeaderlessLogCompactor)
        compactor._metrics = metrics  # type: ignore[attr-defined]
        raw, _ = LeaderlessLogCompactor._encode_batch_payloads([b"a", b"bb"])  # type: ignore[attr-defined]

        class _BlobStore:
            def get_bytes(self, uri: str) -> bytes:
                del uri
                return raw

        compactor._blob_store = _BlobStore()  # type: ignore[attr-defined]
        entry = WalIndexEntry(
            entry_type=EntryType.WAL,
            msg_count=2,
            data_key="s3://bucket/wal",
            encoding="bytes-batch-v1",
            created_at_ms=100,
        )
        candidate = CompactionCandidate(
            start_offset=1,
            end_offset=2,
            msg_count=2,
            entries=(
                IndexedEntry(
                    index_key="llog/orders/partitions/0/index/00000000000000000002",
                    start_offset=1,
                    end_offset=2,
                    entry=entry,
                ),
            ),
        )

        blob, encoding = compactor._build_compacted_blob(candidate)  # type: ignore[attr-defined]

        self.assertEqual(raw, blob)
        self.assertEqual("bytes-batch-v1", encoding)
        snapshot = _snapshot(metrics)
        self.assertEqual(len(raw), snapshot["compaction"]["input_bytes_total"])
        self.assertEqual(len(blob), snapshot["compaction"]["output_bytes_total"])
        self.assertEqual(2, snapshot["compaction"]["compacted_records_total"])

    def test_compact_once_records_success_run(self) -> None:
        metrics = LeaderlessLogMetrics()
        compactor, candidate = self._compactor_for_compact_once(metrics)
        captured_pending: dict[str, PendingCompaction] = {}

        compactor._create_pending_compaction = lambda _tp, pending: captured_pending.update(  # type: ignore[attr-defined]
            pending=pending
        )
        compactor._finish_pending_compaction = lambda _tp, pending: CompactionResult(  # type: ignore[attr-defined]
            topic=_tp.topic,
            partition=_tp.partition,
            start_offset=pending.start_offset,
            end_offset=pending.end_offset,
            count=pending.msg_count,
            index_key="index-key",
            compacted_uri=pending.data_key,
        )

        result = compactor.compact_once("orders", 0)

        self.assertIsNotNone(result)
        self.assertEqual(len(candidate.entries), captured_pending["pending"].input_entry_count)
        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["compaction"]["runs_total"]["success"])
        self.assertEqual(0, snapshot["compaction"]["inflight"])
        self.assertIsNotNone(snapshot["compaction"]["last_success_timestamp_seconds"])
        self.assertEqual(1, snapshot["compaction"]["stage_duration_seconds"]["build_blob:success"]["count"])
        self.assertEqual(1, snapshot["compaction"]["stage_duration_seconds"]["write_blob:success"]["count"])

    def test_compact_once_records_no_candidate_run(self) -> None:
        metrics = LeaderlessLogMetrics()
        compactor = self._compactor_for_outcome(metrics)
        compactor._select_candidate = lambda _tp, max_offsets: None  # type: ignore[attr-defined]

        self.assertIsNone(compactor.compact_once("orders", 0))

        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["compaction"]["runs_total"]["no_candidate"])
        self.assertEqual(
            1,
            snapshot["compaction"]["stage_duration_seconds"]["select_candidate:no_candidate"]["count"],
        )
        self.assertEqual(0, snapshot["compaction"]["inflight"])

    def test_compact_once_records_conflict_run(self) -> None:
        metrics = LeaderlessLogMetrics()
        compactor, _ = self._compactor_for_compact_once(metrics)

        def raise_conflict(_tp: TopicPartition, _pending: PendingCompaction) -> None:
            raise CompactionConflict("busy")

        compactor._create_pending_compaction = raise_conflict  # type: ignore[attr-defined]

        self.assertIsNone(compactor.compact_once("orders", 0))

        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["compaction"]["runs_total"]["conflict"])
        self.assertEqual(0, snapshot["compaction"]["inflight"])

    def test_compact_once_records_recovered_run(self) -> None:
        metrics = LeaderlessLogMetrics()
        compactor = self._compactor_for_outcome(metrics)
        recovered = CompactionResult(
            topic="orders",
            partition=0,
            start_offset=1,
            end_offset=2,
            count=2,
            index_key="index-key",
            compacted_uri="s3://bucket/compacted",
        )

        def recover(_tp: TopicPartition) -> CompactionResult:
            compactor._observe_compaction_recovery("pending_compaction")  # type: ignore[attr-defined]
            return recovered

        compactor._recover_compaction_if_needed = recover  # type: ignore[attr-defined]

        self.assertEqual(recovered, compactor.compact_once("orders", 0))

        snapshot = _snapshot(metrics)
        self.assertEqual(1, snapshot["compaction"]["runs_total"]["recovered"])
        self.assertEqual(1, snapshot["compaction"]["recoveries_total"]["pending_compaction"])

    def test_overwrite_tail_index_entry_accepts_multi_entry_tail_alignment(self) -> None:
        compactor = self._compactor_with_existing_entry(msg_count=2)
        pending = PendingCompaction(
            compaction_id="compaction-1",
            state=CompactionState.WRITING_COMPACTED_INDEX,
            start_offset=1,
            end_offset=6,
            msg_count=6,
            data_key="s3://bucket/compacted",
            encoding="bytes-batch-v1",
            created_at_ms=123,
            tail_start_offset=5,
        )

        index_key = compactor._overwrite_tail_index_entry(  # type: ignore[attr-defined]
            TopicPartition(topic="orders", partition=0),
            pending,
        )

        self.assertEqual("llog/orders/partitions/0/index/00000000000000000006", index_key)
        self.assertEqual("cas", compactor._captured_put["operation"])  # type: ignore[attr-defined]
        written = json.loads(compactor._captured_put["value"].decode("utf-8"))  # type: ignore[attr-defined]
        self.assertEqual("COMPACTED", written["type"])
        self.assertEqual(6, written["msg_count"])

    def test_overwrite_tail_index_entry_accepts_legacy_pending_range(self) -> None:
        compactor = self._compactor_with_existing_entry(msg_count=2)
        pending = PendingCompaction(
            compaction_id="compaction-legacy",
            state=CompactionState.WRITING_COMPACTED_INDEX,
            start_offset=1,
            end_offset=6,
            msg_count=6,
            data_key="s3://bucket/compacted",
            encoding="bytes-batch-v1",
            created_at_ms=123,
        )

        compactor._overwrite_tail_index_entry(  # type: ignore[attr-defined]
            TopicPartition(topic="orders", partition=0),
            pending,
        )

        self.assertEqual("cas", compactor._captured_put["operation"])  # type: ignore[attr-defined]

    def test_overwrite_tail_index_entry_rejects_wrong_tail_alignment(self) -> None:
        compactor = self._compactor_with_existing_entry(msg_count=2)
        pending = PendingCompaction(
            compaction_id="compaction-1",
            state=CompactionState.WRITING_COMPACTED_INDEX,
            start_offset=1,
            end_offset=6,
            msg_count=6,
            data_key="s3://bucket/compacted",
            encoding="bytes-batch-v1",
            created_at_ms=123,
            tail_start_offset=4,
        )

        with self.assertRaisesRegex(
            InconsistentIndexEntry,
            "does not align with compaction range",
        ):
            compactor._overwrite_tail_index_entry(  # type: ignore[attr-defined]
                TopicPartition(topic="orders", partition=0),
                pending,
            )

    def test_acquire_partition_claim_creates_ephemeral_record(self) -> None:
        compactor = object.__new__(LeaderlessLogCompactor)
        compactor._root_prefix = "llog"  # type: ignore[attr-defined]
        captured: dict[str, object] = {}

        def fake_put(
            operation: str,
            key: str,
            value: bytes,
            *,
            partition_key: str,
            expected_version_id: object,
            ephemeral: bool,
        ) -> tuple[str, _FakeVersion]:
            captured.update(
                operation=operation,
                key=key,
                value=json.loads(value.decode("utf-8")),
                partition_key=partition_key,
                expected_version_id=expected_version_id,
                ephemeral=ephemeral,
            )
            return key, _FakeVersion(11)

        compactor._oxia_put = fake_put  # type: ignore[attr-defined]

        claim = compactor.acquire_partition_claim("orders", 0, compactor_id="compactor-1")

        self.assertIsNotNone(claim)
        self.assertEqual("put", captured["operation"])
        self.assertEqual(
            "llog/orders/partitions/0/meta/compactor-claim",
            captured["key"],
        )
        self.assertEqual("orders:0", captured["partition_key"])
        self.assertEqual(oxia.EXPECTED_RECORD_DOES_NOT_EXIST, captured["expected_version_id"])
        self.assertEqual(True, captured["ephemeral"])
        self.assertEqual("compactor-1", captured["value"]["compactor_id"])
        self.assertEqual(11, claim.version_id)

    def test_acquire_partition_claim_returns_none_when_busy(self) -> None:
        compactor = object.__new__(LeaderlessLogCompactor)
        compactor._root_prefix = "llog"  # type: ignore[attr-defined]

        def fake_put(*args, **kwargs) -> None:
            raise oxia.ex.UnexpectedVersionId

        compactor._oxia_put = fake_put  # type: ignore[attr-defined]

        claim = compactor.acquire_partition_claim("orders", 0, compactor_id="compactor-1")

        self.assertIsNone(claim)

    def test_release_partition_claim_uses_expected_version(self) -> None:
        compactor = object.__new__(LeaderlessLogCompactor)
        compactor._root_prefix = "llog"  # type: ignore[attr-defined]
        captured: dict[str, object] = {}

        def fake_delete(
            key: str,
            *,
            partition_key: str,
            expected_version_id: int,
        ) -> bool:
            captured.update(
                key=key,
                partition_key=partition_key,
                expected_version_id=expected_version_id,
            )
            return True

        compactor._oxia_delete = fake_delete  # type: ignore[attr-defined]

        compactor.release_partition_claim(
            CompactorClaim(
                topic="orders",
                partition=0,
                compactor_id="compactor-1",
                claimed_at_ms=123,
                version_id=17,
            )
        )

        self.assertEqual(
            "llog/orders/partitions/0/meta/compactor-claim",
            captured["key"],
        )
        self.assertEqual("orders:0", captured["partition_key"])
        self.assertEqual(17, captured["expected_version_id"])

    def test_discover_partitions_filters_for_control_keys(self) -> None:
        compactor = object.__new__(LeaderlessLogCompactor)
        compactor._root_prefix = "llog"  # type: ignore[attr-defined]
        captured: dict[str, object] = {}

        def fake_range_scan(start_key: str, end_key: str, *, use_index: str):
            captured.update(start_key=start_key, end_key=end_key, use_index=use_index)
            return iter(
                [
                    ("llog/orders/partitions/0/meta/control", b"{}", _FakeVersion(1)),
                    ("llog/orders/partitions/0/index/00000000000000000001", b"{}", _FakeVersion(2)),
                    ("llog/payments/partitions/2/meta/control", b"{}", _FakeVersion(3)),
                    ("llog/bad/partitions/nope/meta/control", b"{}", _FakeVersion(4)),
                ]
            )

        compactor._oxia_range_scan = fake_range_scan  # type: ignore[attr-defined]

        discovered = compactor.discover_partitions()

        self.assertEqual("llog/partition-controls/", captured["start_key"])
        self.assertEqual("llog/partition-controls/~", captured["end_key"])
        self.assertEqual("leaderless-log-partitions", captured["use_index"])
        self.assertEqual(
            {
                TopicPartition(topic="orders", partition=0),
                TopicPartition(topic="payments", partition=2),
            },
            discovered,
        )

    @staticmethod
    def _compactor_with_existing_entry(*, msg_count: int) -> LeaderlessLogCompactor:
        compactor = object.__new__(LeaderlessLogCompactor)
        compactor._root_prefix = "llog"  # type: ignore[attr-defined]
        compactor._captured_put = {}  # type: ignore[attr-defined]
        version = _FakeVersion(7)
        existing = WalIndexEntry(
            entry_type=EntryType.WAL,
            msg_count=msg_count,
            data_key="s3://bucket/wal",
            encoding="bytes-batch-v1",
            created_at_ms=100,
        )

        def fake_get(key: str, *, partition_key: str) -> tuple[str, bytes, _FakeVersion]:
            return key, json.dumps(existing.to_dict()).encode("utf-8"), version

        def fake_put(
            operation: str,
            key: str,
            value: bytes,
            *,
            partition_key: str,
            expected_version_id: int,
        ) -> None:
            compactor._captured_put = {  # type: ignore[attr-defined]
                "operation": operation,
                "key": key,
                "value": value,
                "partition_key": partition_key,
                "expected_version_id": expected_version_id,
            }

        compactor._oxia_get = fake_get  # type: ignore[attr-defined]
        compactor._oxia_put = fake_put  # type: ignore[attr-defined]
        return compactor

    @staticmethod
    def _compactor_for_outcome(metrics: LeaderlessLogMetrics) -> LeaderlessLogCompactor:
        compactor = object.__new__(LeaderlessLogCompactor)
        compactor._metrics = metrics  # type: ignore[attr-defined]
        compactor._root_prefix = "llog"  # type: ignore[attr-defined]
        compactor._recover_pending_append_if_needed = lambda _tp: None  # type: ignore[attr-defined]
        compactor._recover_compaction_if_needed = lambda _tp: None  # type: ignore[attr-defined]
        return compactor

    @staticmethod
    def _compactor_for_compact_once(
        metrics: LeaderlessLogMetrics,
    ) -> tuple[LeaderlessLogCompactor, CompactionCandidate]:
        compactor = LeaderlessLogCompactorTest._compactor_for_outcome(metrics)
        entry = WalIndexEntry(
            entry_type=EntryType.WAL,
            msg_count=2,
            data_key="s3://bucket/wal",
            encoding="bytes-batch-v1",
            created_at_ms=100,
        )
        candidate = CompactionCandidate(
            start_offset=1,
            end_offset=2,
            msg_count=2,
            entries=(
                IndexedEntry(
                    index_key="llog/orders/partitions/0/index/00000000000000000002",
                    start_offset=1,
                    end_offset=2,
                    entry=entry,
                ),
            ),
        )
        compactor._select_candidate = lambda _tp, max_offsets: candidate  # type: ignore[attr-defined]
        compactor._build_compacted_blob = lambda _candidate: (  # type: ignore[attr-defined]
            b"blob",
            "bytes-batch-v1",
        )
        compactor._write_compacted_blob = lambda _tp, _compaction_id, _blob: "s3://bucket/compacted"  # type: ignore[attr-defined]
        compactor._create_pending_compaction = lambda _tp, _pending: None  # type: ignore[attr-defined]
        compactor._finish_pending_compaction = lambda _tp, pending: CompactionResult(  # type: ignore[attr-defined]
            topic=_tp.topic,
            partition=_tp.partition,
            start_offset=pending.start_offset,
            end_offset=pending.end_offset,
            count=pending.msg_count,
            index_key="index-key",
            compacted_uri=pending.data_key,
        )
        return compactor, candidate


if __name__ == "__main__":
    unittest.main()
