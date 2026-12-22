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

    def test_index_only_read_and_patch_preserves_body(self, tmpdir):
        """Index-only reads and partial patches leave the body and neighbors untouched."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("idx_patch", "data", index_data_size=4)
            ds = store.open_dataset("idx_patch", "data")

            ds.write_with_index_data(100, b"body-100", bytes([1, 2, 3, 4]))
            ds.write_with_index_data(101, b"body-101", bytes([5, 6, 7, 8]))

            assert ds.read_index_data(100) == (100, bytes([1, 2, 3, 4]))
            assert ds.read_latest_index_data() == (101, bytes([5, 6, 7, 8]))

            ds.write_index_data(100, 1, bytes([9, 8]))

            assert ds.read_index_data(100) == (100, bytes([1, 9, 8, 4]))
            assert ds.read_with_index_data(100) == (
                100,
                b"body-100",
                bytes([1, 9, 8, 4]),
            )
            assert ds.read(100) == (100, b"body-100")
            assert ds.read_index_data(101) == (101, bytes([5, 6, 7, 8]))
            assert ds.read_latest_index_data() == (101, bytes([5, 6, 7, 8]))

            ds.write_index_data(101, 1, bytes([9, 8]))
            assert ds.read_latest_index_data() == (101, bytes([5, 9, 8, 8]))
            assert ds.read(101) == (101, b"body-101")

    def test_index_only_reads_absence_and_latest_no_fallback(self, tmpdir):
        """Index-only reads return None for absent/deleted entries; latest does not fall back."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("idx_only_absent", "data", index_data_size=4)
            ds = store.open_dataset("idx_only_absent", "data")

            assert ds.read_index_data(100) is None
            assert ds.read_latest_index_data() is None

            ds.write_with_index_data(-1, b"neg", bytes([1, 2, 3, 4]))
            ds.write_with_index_data(200, b"latest", bytes([5, 6, 7, 8]))

            # -1 is an exact timestamp and never means latest.
            assert ds.read_index_data(-1) == (-1, bytes([1, 2, 3, 4]))
            assert ds.read_index_data(-2) is None
            assert ds.read_latest_index_data() == (200, bytes([5, 6, 7, 8]))

            ds.delete(200)
            assert ds.read_index_data(200) is None
            assert ds.read_latest_index_data() is None

    def test_index_only_zero_width(self, tmpdir):
        """N=0 datasets expose present empty index data and reject patch bytes."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("idx_only_zero", "data", index_data_size=0)
            ds = store.open_dataset("idx_only_zero", "data")

            ds.write(7, b"zero-body")
            assert ds.read_index_data(7) == (7, b"")
            assert ds.read_latest_index_data() == (7, b"")

            ds.write_index_data(7, 0, b"")
            assert ds.read_index_data(7) == (7, b"")
            assert ds.read(7) == (7, b"zero-body")

            with pytest.raises(timslite.TmslInvalidDataError):
                ds.write_index_data(7, 0, bytes([9]))
            with pytest.raises(timslite.TmslInvalidDataError):
                ds.write_index_data(7, 1, b"")
            with pytest.raises(timslite.TmslNotFoundError):
                ds.write_index_data(8, 0, b"")

    def test_index_only_invalid_offsets_and_missing_targets(self, tmpdir):
        """Invalid offsets and missing targets raise without data changes."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("idx_only_offsets", "data", index_data_size=4)
            ds = store.open_dataset("idx_only_offsets", "data")
            ds.write_with_index_data(100, b"body-100", bytes([1, 2, 3, 4]))

            # offset == N is allowed only for an empty slice.
            ds.write_index_data(100, 4, b"")

            for offset, patch in [
                (-1, bytes([9])),
                (4, bytes([9])),
                (5, b""),
                (2, bytes([9, 8, 7])),
                (0, bytes([9, 8, 7, 6, 5])),
            ]:
                with pytest.raises(timslite.TmslInvalidDataError):
                    ds.write_index_data(100, offset, patch)

            with pytest.raises(timslite.TmslNotFoundError):
                ds.write_index_data(999, 0, bytes([9]))
            with pytest.raises(timslite.TmslNotFoundError):
                ds.write_index_data(999, 0, b"")

            assert ds.read_index_data(100) == (100, bytes([1, 2, 3, 4]))
            assert ds.read(100) == (100, b"body-100")
            assert ds.latest_timestamp == 100

            ds.delete(100)
            with pytest.raises(timslite.TmslNotFoundError):
                ds.write_index_data(100, 0, bytes([9]))

    def test_index_only_reads_work_read_only_and_writes_are_rejected(self, tmpdir):
        """Index-only reads work on a read-only store while patches are rejected."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("idx_only_ro", "data", index_data_size=4)
            ds = store.open_dataset("idx_only_ro", "data")
            ds.write_with_index_data(7, b"body-7", bytes([1, 2, 3, 4]))
            ds.flush()

        config = timslite.StoreConfig(read_only=True)
        with timslite.Store.open(tmpdir, config) as store:
            ds = store.open_dataset("idx_only_ro", "data")
            assert ds.read_index_data(7) == (7, bytes([1, 2, 3, 4]))
            assert ds.read_latest_index_data() == (7, bytes([1, 2, 3, 4]))
            with pytest.raises(RuntimeError):
                ds.write_index_data(7, 1, bytes([9, 8]))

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