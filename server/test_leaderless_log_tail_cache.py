from __future__ import annotations

import unittest
import tempfile

from server.leaderless_log_tail_cache import BrokerTailCache, FileBackedTailCache


class BrokerTailCacheTest(unittest.TestCase):
    def test_reads_contiguous_records_from_requested_offset(self) -> None:
        cache = BrokerTailCache(max_bytes=1024)
        cache.append_records("orders", 0, 1, [b"a", b"b"])
        cache.append_records("orders", 0, 3, [b"c"])

        result = cache.read_records("orders", 0, 2, 1024)

        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual(3, result.high_watermark)
        self.assertEqual(4, result.next_fetch_offset)
        self.assertEqual([(2, b"b"), (3, b"c")], [
            (record.offset, record.payload) for record in result.records
        ])

    def test_returns_none_when_requested_offset_was_evicted(self) -> None:
        cache = BrokerTailCache(max_bytes=2)
        cache.append_records("orders", 0, 1, [b"a", b"b"])
        cache.append_records("orders", 0, 3, [b"c"])

        self.assertIsNone(cache.read_records("orders", 0, 1, 1024))
        result = cache.read_records("orders", 0, 3, 1024)
        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual(3, result.high_watermark)

    def test_handles_out_of_order_append_observation(self) -> None:
        cache = BrokerTailCache(max_bytes=1024)
        cache.append_records("orders", 0, 3, [b"c"])
        cache.append_records("orders", 0, 1, [b"a", b"b"])

        result = cache.read_records("orders", 0, 1, 1024)

        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual([b"a", b"b", b"c"], [
            record.payload for record in result.records
        ])

    def test_respects_byte_cap_after_first_record(self) -> None:
        cache = BrokerTailCache(max_bytes=1024)
        cache.append_records("orders", 0, 1, [b"aaaa", b"bbbb"])

        result = cache.read_records("orders", 0, 1, 5)

        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual([b"aaaa"], [record.payload for record in result.records])
        self.assertEqual(2, result.next_fetch_offset)

    def test_returns_empty_read_at_cached_tail(self) -> None:
        cache = BrokerTailCache(max_bytes=1024)
        cache.append_records("orders", 0, 1, [b"a", b"b"])

        result = cache.read_records("orders", 0, 3, 1024)

        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual(2, result.high_watermark)
        self.assertEqual(3, result.next_fetch_offset)
        self.assertEqual(0, result.payload_bytes)
        self.assertEqual((), result.records)


class FileBackedTailCacheTest(unittest.TestCase):
    def test_reads_records_written_by_another_cache_instance(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            writer_cache = FileBackedTailCache(tmpdir, max_bytes=1024)
            reader_cache = FileBackedTailCache(tmpdir, max_bytes=1024)

            writer_cache.append_records("orders", 0, 1, [b"a", b"b"])
            writer_cache.append_records("orders", 0, 3, [b"c"])

            result = reader_cache.read_records("orders", 0, 2, 1024)

            self.assertIsNotNone(result)
            assert result is not None
            self.assertEqual(3, result.high_watermark)
            self.assertEqual(4, result.next_fetch_offset)
            self.assertEqual([(2, b"b"), (3, b"c")], [
                (record.offset, record.payload) for record in result.records
            ])

    def test_returns_none_when_file_backed_segment_was_evicted(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cache = FileBackedTailCache(tmpdir, max_bytes=2)

            cache.append_records("orders", 0, 1, [b"a", b"b"])
            cache.append_records("orders", 0, 3, [b"c"])

            self.assertIsNone(cache.read_records("orders", 0, 1, 1024))
            result = cache.read_records("orders", 0, 3, 1024)
            self.assertIsNotNone(result)
            assert result is not None
            self.assertEqual([b"c"], [record.payload for record in result.records])

    def test_returns_empty_read_at_file_backed_cached_tail(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cache = FileBackedTailCache(tmpdir, max_bytes=1024)
            cache.append_records("orders", 0, 1, [b"a", b"b"])

            result = cache.read_records("orders", 0, 3, 1024)

            self.assertIsNotNone(result)
            assert result is not None
            self.assertEqual(2, result.high_watermark)
            self.assertEqual(3, result.next_fetch_offset)
            self.assertEqual(0, result.payload_bytes)
            self.assertEqual((), result.records)


if __name__ == "__main__":
    unittest.main()
