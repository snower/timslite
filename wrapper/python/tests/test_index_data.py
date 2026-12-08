"""Fixed-length index data API tests."""

import time

import pytest
import timslite


class TestIndexData:
    def test_write_append_roundtrip(self, tmpdir):
        """Explicit write + same-timestamp append replaces index data."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("idx", "data", index_data_size=3)
            ds = store.open_dataset("idx", "data")

            ds.write_with_index_data(100, b"a", bytes([1, 2, 3]))
            ds.append_with_index_data(100, b"b", bytes([4, 5, 6]))

            assert ds.read_with_index_data(100) == (100, b"ab", bytes([4, 5, 6]))
            # Ordinary read keeps its existing two-tuple shape.
            assert ds.read(100) == (100, b"ab")

    def test_missing_and_latest_behavior(self, tmpdir):
        """Missing timestamps return None; latest does not fall back after delete."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("idx_latest", "data", index_data_size=3)
            ds = store.open_dataset("idx_latest", "data")

            ds.write_with_index_data(100, b"a", bytes([1, 2, 3]))
            ds.write_with_index_data(200, b"c", bytes([7, 8, 9]))

            assert ds.read_with_index_data(999) is None
            assert ds.read_latest_with_index_data() == (200, b"c", bytes([7, 8, 9]))

            ds.delete(200)
            assert ds.read_latest_with_index_data() is None
            assert ds.read_with_index_data(100) == (100, b"a", bytes([1, 2, 3]))

    def test_invalid_length_has_no_side_effects(self, tmpdir):
        """Wrong index length raises and leaves the record unchanged."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("idx_bad_len", "data", index_data_size=3)
            ds = store.open_dataset("idx_bad_len", "data")

            ds.write_with_index_data(100, b"body", bytes([1, 2, 3]))

            with pytest.raises(timslite.TmslInvalidDataError):
                ds.write_with_index_data(100, b"replaced", bytes([1, 2]))
            with pytest.raises(timslite.TmslInvalidDataError):
                ds.write_with_index_data(101, b"new", b"")
            with pytest.raises(timslite.TmslInvalidDataError):
                ds.append_with_index_data(100, b"", bytes([1, 2]))

            assert ds.read_with_index_data(100) == (100, b"body", bytes([1, 2, 3]))
            assert ds.read_with_index_data(101) is None

    def test_zero_index_data_size_accepts_only_empty(self, tmpdir):
        """N = 0 datasets accept empty index data and reject non-empty."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("idx_zero", "data", index_data_size=0)
            ds = store.open_dataset("idx_zero", "data")

            ds.write_with_index_data(1, b"a", b"")
            assert ds.read_with_index_data(1) == (1, b"a", b"")

            with pytest.raises(timslite.TmslInvalidDataError):
                ds.write_with_index_data(2, b"b", bytes([9]))

    def test_ordinary_write_preserves_or_zero_fills(self, tmpdir):
        """Ordinary write keeps existing index data and zero-fills new records."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("idx_ordinary", "data", index_data_size=2)
            ds = store.open_dataset("idx_ordinary", "data")

            ds.write_with_index_data(10, b"a", bytes([0xAA, 0xBB]))
            ds.write(10, b"b")
            assert ds.read_with_index_data(10) == (10, b"b", bytes([0xAA, 0xBB]))

            ds.write(20, b"c")
            assert ds.read_with_index_data(20) == (20, b"c", bytes([0, 0]))

    def test_now_variants_use_wall_clock(self, tmpdir):
        """write_now/append_now index variants follow the existing clock convention."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("idx_now", "data", index_data_size=3)
            ds = store.open_dataset("idx_now", "data")

            before = int(time.time())
            ds.write_now_with_index_data(b"now", bytes([1, 2, 3]))
            after = int(time.time())

            ts, data, index = ds.read_latest_with_index_data()
            assert before <= ts <= after
            assert (data, index) == (b"now", bytes([1, 2, 3]))

            before_append = int(time.time())
            ds.append_now_with_index_data(b"-more", bytes([4, 5, 6]))
            after_append = int(time.time())

            ts2, data2, index2 = ds.read_latest_with_index_data()
            assert ts <= ts2 <= after_append
            assert before_append <= ts2 <= after_append
            if ts2 == ts:
                assert data2 == b"now-more"
            else:
                assert data2 == b"-more"
            assert index2 == bytes([4, 5, 6])