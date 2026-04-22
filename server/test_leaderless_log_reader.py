import unittest

from server.leaderless_log_common import EntryType, TopicPartition, encode_batch_payloads
from server.leaderless_log_reader import LeaderlessLogReader, ResolvedEntry
from server.leaderless_log_writer import LeaderlessLogWriter, SharedAppendGroup


class _CustomCompactedReader:
    def read_offset(self, entry: ResolvedEntry, offset: int) -> bytes:
        del entry, offset
        return b"custom"


class LeaderlessLogReaderCompactedTest(unittest.TestCase):
    def test_default_reader_decodes_compacted_bytes_batch(self) -> None:
        reader = object.__new__(LeaderlessLogReader)
        reader._compacted_reader = None  # type: ignore[attr-defined]
        blob, encoding = encode_batch_payloads([b"alpha", b"beta"])
        entry = ResolvedEntry(
            start_offset=10,
            end_offset=11,
            msg_count=2,
            entry_type=EntryType.COMPACTED,
            data_key="s3://bucket/compacted",
            encoding=encoding,
            created_at_ms=1,
            source="index",
        )

        self.assertEqual(b"alpha", reader._decode_entry_message(entry, 10, blob))
        self.assertEqual(b"beta", reader._decode_entry_message(entry, 11, blob))

    def test_custom_compacted_reader_takes_precedence(self) -> None:
        reader = object.__new__(LeaderlessLogReader)
        reader._compacted_reader = _CustomCompactedReader()  # type: ignore[attr-defined]
        entry = ResolvedEntry(
            start_offset=1,
            end_offset=1,
            msg_count=1,
            entry_type=EntryType.COMPACTED,
            data_key="s3://bucket/compacted",
            encoding="custom",
            created_at_ms=1,
            source="index",
        )

        self.assertEqual(b"custom", reader._decode_entry_message(entry, 1, b"unused"))

    def test_index_scan_end_key_stays_inside_index_prefix(self) -> None:
        reader = object.__new__(LeaderlessLogReader)
        reader._root_prefix = "llog"  # type: ignore[attr-defined]

        self.assertEqual(
            "llog/orders/partitions/0/index/~",
            reader._index_scan_end_key(TopicPartition("orders", 0)),
        )


class LeaderlessLogReaderSharedWalTest(unittest.TestCase):
    def test_decode_record_slices_full_shared_blob_before_decoding(self) -> None:
        writer = object.__new__(LeaderlessLogWriter)
        prepared = writer._prepare_shared_groups(
            [
                SharedAppendGroup(topic="orders", partition=0, payloads=[b"alpha"]),
                SharedAppendGroup(topic="orders", partition=1, payloads=[b"beta"]),
            ]
        )
        shared_blob, layouts = writer._encode_shared_blob(prepared, created_at_ms=1)
        layout = next(layout for layout in layouts if layout.tp.partition == 1)

        reader = object.__new__(LeaderlessLogReader)
        reader._compacted_reader = None  # type: ignore[attr-defined]
        entry = ResolvedEntry(
            start_offset=1,
            end_offset=1,
            msg_count=1,
            entry_type=EntryType.WAL,
            data_key="s3://bucket/shared",
            encoding=layout.encoding,
            created_at_ms=1,
            source="index",
            byte_offset=layout.body_offset,
            byte_length=layout.body_length,
        )

        self.assertEqual(b"beta", reader.decode_record(entry, 1, shared_blob))


if __name__ == "__main__":
    unittest.main()
