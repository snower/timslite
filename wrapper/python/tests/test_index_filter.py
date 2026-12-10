"""Compiled index-filter API tests."""

import gc
import struct

import pytest
import timslite

U64_MAX = (1 << 64) - 1


def _le64(value):
    return struct.pack("<Q", value)


def _le_double(value):
    return struct.pack("<d", value)


def _make_dataset(tmpdir, name="idx_filter", index_data_size=8):
    store = timslite.Store.open(tmpdir)
    store.create_dataset(name, "data", index_data_size=index_data_size)
    return store, store.open_dataset(name, "data")


def _populate(ds):
    ds.write_with_index_data(100, b"a", _le64(U64_MAX))
    ds.write_with_index_data(101, b"bb", _le64(1))
    ds.write_with_index_data(102, b"ccc", _le64(U64_MAX))


def _nested_not(levels):
    value = {}
    for _ in range(levels):
        value = {"$not": value}
    return value


def _nested_lists(levels, value=1):
    for _ in range(levels):
        value = [value]
    return value


class TestCompiledIndexFilter:
    def test_u64_max_filter_and_reuse_across_queries(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            _populate(ds)
            compiled = ds.compile_index_filter({"<Q0": U64_MAX})
            assert isinstance(compiled, timslite.CompiledIndexFilter)

            expected = [(100, b"a"), (102, b"ccc")]
            # Reuse the same compiled filter for every public query form.
            assert ds.query_all_with_index_filter(100, 102, compiled) == expected
            assert ds.query_all_with_index_filter(100, 102, compiled) == expected
            assert list(ds.query_with_index_filter(100, 102, compiled)) == expected
            assert list(ds.query_length_with_index_filter(100, 102, compiled)) == [
                (100, 1),
                (102, 3),
            ]
            assert ds.query_length_all_with_index_filter(100, 102, compiled) == [
                (100, 1),
                (102, 3),
            ]
            assert ds.query_exist_with_index_filter(100, 102, compiled) == bytes([0b101])
        finally:
            store.close()

    def test_query_and_query_length_remain_iterators(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            _populate(ds)
            compiled = ds.compile_index_filter({"<Q0": U64_MAX})
            body_iter = ds.query_with_index_filter(100, 102, compiled)
            length_iter = ds.query_length_with_index_filter(100, 102, compiled)

            assert iter(body_iter) is body_iter
            assert iter(length_iter) is length_iter
            assert not isinstance(body_iter, list)
            assert not isinstance(length_iter, list)
            assert next(body_iter) == (100, b"a")
            assert next(length_iter) == (100, 1)
            assert body_iter.skip(1).collect_all() == []
            assert length_iter.skip(1).collect_all() == []
        finally:
            store.close()

    def test_iterator_keeps_filter_after_python_release(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            _populate(ds)
            compiled = ds.compile_index_filter({"<Q0": U64_MAX})
            body_iter = ds.query_with_index_filter(100, 102, compiled)
            length_iter = ds.query_length_with_index_filter(100, 102, compiled)
            del compiled
            gc.collect()

            assert body_iter.collect_all() == [(100, b"a"), (102, b"ccc")]
            assert length_iter.collect_all() == [(100, 1), (102, 3)]
        finally:
            store.close()

    def test_rejects_bool_operand(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            with pytest.raises(timslite.TmslInvalidDataError):
                ds.compile_index_filter({"<Q0": True})
            with pytest.raises(timslite.TmslInvalidDataError):
                ds.compile_index_filter({"<Q0": {"$in": [False]}})
        finally:
            store.close()

    def test_integer_range_preserves_exact_u64(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            ds.compile_index_filter({"<Q0": U64_MAX})
            ds.compile_index_filter({"<Q0": 1 << 63})  # i64 overflow, valid as u64
            ds.compile_index_filter({"<q0": -(1 << 63)})

            with pytest.raises(timslite.TmslInvalidDataError):
                ds.compile_index_filter({"<Q0": 1 << 64})
            with pytest.raises(timslite.TmslInvalidDataError):
                ds.compile_index_filter({"<q0": -(1 << 63) - 1})
            with pytest.raises(timslite.TmslInvalidDataError):
                ds.compile_index_filter({"<q0": 1 << 63})
        finally:
            store.close()

    def test_rejects_non_finite_floats(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            for value in (float("nan"), float("inf"), float("-inf")):
                with pytest.raises(timslite.TmslInvalidDataError):
                    ds.compile_index_filter({"<d0": value})
        finally:
            store.close()

    def test_float_double_filter_matches_exactly(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            ds.write_with_index_data(1, b"x", _le_double(1.0))
            ds.write_with_index_data(2, b"y", _le_double(2.5))
            compiled = ds.compile_index_filter({"<d0": 1.0})
            assert ds.query_all_with_index_filter(1, 2, compiled) == [(1, b"x")]
        finally:
            store.close()

    def test_rejects_cycles_with_paths(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            cyclic_dict = {}
            cyclic_dict["$not"] = cyclic_dict
            with pytest.raises(timslite.TmslInvalidDataError) as exc_info:
                ds.compile_index_filter(cyclic_dict)
            assert "$not" in str(exc_info.value)

            cyclic_list = []
            cyclic_list.append(cyclic_list)
            with pytest.raises(timslite.TmslInvalidDataError) as exc_info:
                ds.compile_index_filter({"$or": cyclic_list})
            assert "$or[0]" in str(exc_info.value)
        finally:
            store.close()

    def test_depth_limit_with_paths(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            ds.compile_index_filter(_nested_not(31))
            with pytest.raises(timslite.TmslInvalidDataError) as exc_info:
                ds.compile_index_filter(_nested_not(32))
            message = str(exc_info.value)
            assert "max depth" in message
            assert "$not" in message
        finally:
            store.close()

    def test_nested_list_container_depth_is_bounded_with_path(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            with pytest.raises(timslite.TmslInvalidDataError) as exc_info:
                ds.compile_index_filter({"$or": _nested_lists(129)})
            message = str(exc_info.value)
            assert "max container depth 128" in message
            assert "[0]" in message
        finally:
            store.close()

    def test_rejects_non_utf8_string_keys(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            with pytest.raises(timslite.TmslInvalidDataError) as exc_info:
                ds.compile_index_filter({"\ud800": 1})
            assert "UTF-8" in str(exc_info.value)
        finally:
            store.close()

    def test_rejects_invalid_types_with_paths(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            with pytest.raises(timslite.TmslInvalidDataError) as exc_info:
                ds.compile_index_filter({"$or": [None]})
            assert "$or[0]" in str(exc_info.value)

            with pytest.raises(timslite.TmslInvalidDataError) as exc_info:
                ds.compile_index_filter({"$or": [(1, 2)]})
            assert "$or[0]" in str(exc_info.value)

            with pytest.raises(timslite.TmslInvalidDataError) as exc_info:
                ds.compile_index_filter({"<Q0": b"bytes"})
            assert "<Q0" in str(exc_info.value)

            with pytest.raises(timslite.TmslInvalidDataError) as exc_info:
                ds.compile_index_filter({1: 2})
            assert "key" in str(exc_info.value).lower()

            with pytest.raises(timslite.TmslInvalidDataError):
                ds.compile_index_filter([("<Q0", 1)])
        finally:
            store.close()

    def test_operator_validation_is_delegated_to_core(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            with pytest.raises(timslite.TmslInvalidDataError) as exc_info:
                ds.compile_index_filter({"<Q0": {"$bogus": 1}})
            assert "unknown field operator" in str(exc_info.value)
        finally:
            store.close()

    def test_cross_width_reuse_is_rejected_even_for_empty_ranges(self, tmpdir):
        store, wide = _make_dataset(tmpdir, "wide", 8)
        try:
            store.create_dataset("narrow", "data", index_data_size=4)
            narrow = store.open_dataset("narrow", "data")
            compiled = wide.compile_index_filter({"<Q0": 1})

            with pytest.raises(timslite.TmslInvalidDataError):
                narrow.query_all_with_index_filter(1, 1, compiled)
            with pytest.raises(timslite.TmslInvalidDataError):
                narrow.query_with_index_filter(1, 1, compiled)
            with pytest.raises(timslite.TmslInvalidDataError):
                narrow.query_exist_with_index_filter(1, 1, compiled)
            with pytest.raises(timslite.TmslInvalidDataError):
                narrow.query_length_with_index_filter(1, 1, compiled)
            with pytest.raises(timslite.TmslInvalidDataError):
                narrow.query_length_all_with_index_filter(1, 1, compiled)
        finally:
            store.close()

    def test_existing_unfiltered_queries_are_unchanged(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            _populate(ds)
            assert ds.query_all(100, 102) == [
                (100, b"a"),
                (101, b"bb"),
                (102, b"ccc"),
            ]
            assert list(ds.query(100, 102)) == [
                (100, b"a"),
                (101, b"bb"),
                (102, b"ccc"),
            ]
            assert ds.query_exist(100, 102) == bytes([0b111])
            assert list(ds.query_length(100, 102)) == [(100, 1), (101, 2), (102, 3)]
            assert ds.query_length_all(100, 102) == [(100, 1), (101, 2), (102, 3)]
        finally:
            store.close()

    def test_compiled_filter_exported_from_package(self):
        from timslite import CompiledIndexFilter

        assert CompiledIndexFilter is timslite.CompiledIndexFilter
        assert "CompiledIndexFilter" in timslite.__all__


class TestFilteredPointReadsAndCounts:
    def test_filtered_point_reads_keep_existing_return_types(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            _populate(ds)
            compiled = ds.compile_index_filter({"<Q0": U64_MAX})

            body = ds.read_with_index_filter(100, compiled)
            assert body == (100, b"a")
            assert isinstance(body, tuple)
            assert isinstance(body[0], int)
            assert isinstance(body[1], bytes)

            latest = ds.read_latest_with_index_filter(compiled)
            assert latest == (102, b"ccc")
            assert isinstance(latest[1], bytes)

            assert ds.read_with_index_filter(101, compiled) is None
            assert ds.read_with_index_filter(999, compiled) is None
            # Latest is 102 (non-matching); do not fall back to 101.
            assert ds.read_latest_with_index_filter(
                ds.compile_index_filter({"<Q0": 1})
            ) is None
            assert ds.read_with_index_filter(
                101, ds.compile_index_filter({"<Q0": 1})
            ) == (101, b"bb")

            assert ds.read_exist_with_index_filter(100, compiled) is True
            assert ds.read_exist_with_index_filter(101, compiled) is False
            assert ds.read_exist_with_index_filter(999, compiled) is False

            assert ds.read_length_with_index_filter(100, compiled) == 1
            assert ds.read_length_with_index_filter(102, compiled) == 3
            assert ds.read_length_with_index_filter(101, compiled) is None
            assert ds.read_length_with_index_filter(999, compiled) is None
        finally:
            store.close()

    def test_filtered_latest_never_falls_back_to_earlier_match(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            ds.write_with_index_data(100, b"old", _le64(7))
            ds.write_with_index_data(101, b"latest", _le64(8))
            compiled = ds.compile_index_filter({"<Q0": 7})

            assert ds.read_with_index_filter(100, compiled) == (100, b"old")
            assert ds.read_latest_with_index_filter(compiled) is None
            assert ds.read_latest() == (101, b"latest")
        finally:
            store.close()

    def test_stored_empty_record_is_present_with_zero_length(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            ds.write_with_index_data(1, b"", _le64(7))
            compiled = ds.compile_index_filter({"<Q0": 7})

            assert ds.read_with_index_filter(1, compiled) == (1, b"")
            assert ds.read_length_with_index_filter(1, compiled) == 0
            assert ds.read_exist_with_index_filter(1, compiled) is True
        finally:
            store.close()

    def test_width_mismatch_is_an_error_without_candidates(self, tmpdir):
        store, wide = _make_dataset(tmpdir, "wide", 8)
        try:
            store.create_dataset("narrow", "data", index_data_size=4)
            narrow = store.open_dataset("narrow", "data")
            compiled = wide.compile_index_filter({"<Q0": 1})

            with pytest.raises(timslite.TmslInvalidDataError):
                narrow.read_with_index_filter(1, compiled)
            with pytest.raises(timslite.TmslInvalidDataError):
                narrow.read_latest_with_index_filter(compiled)
            with pytest.raises(timslite.TmslInvalidDataError):
                narrow.read_exist_with_index_filter(1, compiled)
            with pytest.raises(timslite.TmslInvalidDataError):
                narrow.read_length_with_index_filter(1, compiled)
            with pytest.raises(timslite.TmslInvalidDataError):
                narrow.count_with_index_filter(1, 1, compiled)
            with pytest.raises(timslite.TmslInvalidDataError):
                narrow.count_with_index_filter(2, 1, compiled)
        finally:
            store.close()

    def test_counts_are_python_ints_with_inclusive_and_empty_ranges(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            _populate(ds)
            compiled = ds.compile_index_filter({"<Q0": U64_MAX})

            unfiltered = ds.count(100, 102)
            assert unfiltered == 3
            assert isinstance(unfiltered, int)
            assert ds.count(100, 100) == 1
            assert ds.count(200, 300) == 0
            assert ds.count(102, 100) == 0

            filtered = ds.count_with_index_filter(100, 102, compiled)
            assert filtered == 2
            assert isinstance(filtered, int)
            assert ds.count_with_index_filter(101, 101, compiled) == 0
            assert ds.count_with_index_filter(200, 300, compiled) == 0
            assert ds.count_with_index_filter(102, 100, compiled) == 0
        finally:
            store.close()

    def test_count_matches_query_visibility_and_exact_negative_timestamps(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            _populate(ds)
            assert ds.count(100, 102) == len(ds.query_all(100, 102))

            ds.delete(101)
            assert ds.count(100, 102) == 2
            assert ds.count(100, 102) == len(ds.query_all(100, 102))

            store.create_dataset("negative", "data", index_data_size=8)
            negative = store.open_dataset("negative", "data")
            negative.write_with_index_data(-2, b"a", _le64(1))
            negative.write_with_index_data(0, b"b", _le64(1))
            negative.write_with_index_data(5, b"c", _le64(1))

            assert negative.count(-2, 5) == 3
            assert negative.count(-1, 5) == 2
            assert negative.count(-2, -2) == 1
            assert negative.count(-3, -3) == 0
            assert negative.count(6, 5) == 0
        finally:
            store.close()