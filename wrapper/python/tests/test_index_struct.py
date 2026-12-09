"""Compiled fixed-length index struct codec tests."""

import math
import struct

import pytest
import timslite

I64_MIN = -(1 << 63)
I64_MAX = (1 << 63) - 1
U64_MAX = (1 << 64) - 1


def _make_dataset(tmpdir, name="idx_struct", index_data_size=10):
    store = timslite.Store.open(tmpdir)
    store.create_dataset(name, "data", index_data_size=index_data_size)
    return store, store.open_dataset(name, "data")


def _dummy_index(index_data_size):
    return bytes(index_data_size)


class TestCompiledIndexStructCodec:
    def test_big_endian_hbi_round_trip(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            compiled = ds.compile_index_struct(">HBI")
            assert isinstance(compiled, timslite.CompiledIndexStruct)
            encoded = compiled.encode([42, 7, 1000])
            assert isinstance(encoded, bytes)
            assert encoded == bytes([0x00, 0x2A, 0x07, 0x00, 0x00, 0x03, 0xE8, 0, 0, 0])
            assert compiled.decode(encoded) == [42, 7, 1000]
        finally:
            store.close()

    def test_default_byte_order_matches_big_endian(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            plain = ds.compile_index_struct("HBI")
            explicit = ds.compile_index_struct(">HBI")
            assert plain.encode([42, 7, 1000]) == explicit.encode([42, 7, 1000])
        finally:
            store.close()

    def test_little_endian_hbi_round_trip(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            compiled = ds.compile_index_struct("<HBI")
            encoded = compiled.encode([42, 7, 1000])
            assert encoded == bytes([0x2A, 0x00, 0x07, 0xE8, 0x03, 0x00, 0x00, 0, 0, 0])
            assert compiled.decode(encoded) == [42, 7, 1000]
        finally:
            store.close()

    def test_encoded_bytes_write_filter_and_read(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            compiled = ds.compile_index_struct(">HBI")
            index_data = compiled.encode([42, 7, 1000])
            ds.write_with_index_data(100, b"a", index_data)

            read = ds.read_with_index_data(100)
            assert read is not None
            _, data, stored_index = read
            assert data == b"a"
            assert compiled.decode(stored_index) == [42, 7, 1000]

            filter_ = ds.compile_index_filter({"H0": 42, "B2": 7, "I3": 1000})
            assert ds.query_all_with_index_filter(100, 100, filter_) == [(100, b"a")]
        finally:
            store.close()

    def test_decode_ignores_nonzero_trailing_bytes(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            compiled = ds.compile_index_struct(">HBI")
            raw = bytearray(compiled.encode([42, 7, 1000]))
            raw[7:10] = b"\x01\x02\x03"
            assert compiled.decode(bytes(raw)) == [42, 7, 1000]
        finally:
            store.close()

    def test_full_width_signed_and_unsigned_integers(self, tmpdir):
        store, ds = _make_dataset(tmpdir, index_data_size=16)
        try:
            compiled = ds.compile_index_struct(">qQ")
            encoded = compiled.encode([I64_MIN, U64_MAX])
            assert encoded == bytes(
                [0x80, 0, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]
            )
            assert compiled.decode(encoded) == [I64_MIN, U64_MAX]
        finally:
            store.close()

    def test_float_double_preserves_negative_zero(self, tmpdir):
        store, ds = _make_dataset(tmpdir, index_data_size=8)
        try:
            compiled = ds.compile_index_struct(">d")
            encoded = compiled.encode([-0.0])
            assert encoded == struct.pack(">d", -0.0)
            decoded = compiled.decode(encoded)
            assert math.copysign(1.0, decoded[0]) == -1.0
        finally:
            store.close()

    def test_float_field_exact_narrowing(self, tmpdir):
        store, ds = _make_dataset(tmpdir, index_data_size=4)
        try:
            compiled = ds.compile_index_struct(">f")
            assert compiled.decode(compiled.encode([1.5])) == [1.5]
            with pytest.raises(timslite.TmslInvalidDataError):
                compiled.encode([0.1])
        finally:
            store.close()

    def test_detached_codec_survives_dataset_close(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        compiled = ds.compile_index_struct(">HBI")
        encoded = compiled.encode([42, 7, 1000])
        store.close()
        assert compiled.decode(encoded) == [42, 7, 1000]
        assert compiled.encode([1, 2, 3]) == bytes([0, 1, 2, 0, 0, 0, 3, 0, 0, 0])

    def test_zero_width_empty_layout(self, tmpdir):
        store, ds = _make_dataset(tmpdir, name="zero", index_data_size=0)
        try:
            compiled = ds.compile_index_struct("")
            assert compiled.encode([]) == b""
            assert compiled.decode(b"") == []
            with pytest.raises(timslite.TmslInvalidDataError):
                ds.compile_index_struct("<")
        finally:
            store.close()

    def test_accepts_tuple_input(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            compiled = ds.compile_index_struct(">HBI")
            assert compiled.encode((42, 7, 1000)) == compiled.encode([42, 7, 1000])
        finally:
            store.close()


class TestCompiledIndexStructRejections:
    def test_rejects_booleans(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            compiled = ds.compile_index_struct(">HBI")
            with pytest.raises(timslite.TmslInvalidDataError):
                compiled.encode([True, 7, 1000])
            with pytest.raises(timslite.TmslInvalidDataError):
                compiled.encode([42, False, 1000])
        finally:
            store.close()

    def test_rejects_none_and_strings(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            compiled = ds.compile_index_struct(">HBI")
            with pytest.raises(timslite.TmslInvalidDataError):
                compiled.encode([None, 7, 1000])
            with pytest.raises(timslite.TmslInvalidDataError):
                compiled.encode(["42", 7, 1000])
        finally:
            store.close()

    def test_rejects_non_sequence_input(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            compiled = ds.compile_index_struct(">HBI")
            with pytest.raises(timslite.TmslInvalidDataError):
                compiled.encode(42)
            with pytest.raises(timslite.TmslInvalidDataError):
                compiled.encode({"a": 1})
        finally:
            store.close()

    def test_rejects_wrong_value_count(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            compiled = ds.compile_index_struct(">HBI")
            with pytest.raises(timslite.TmslInvalidDataError):
                compiled.encode([42, 7])
            with pytest.raises(timslite.TmslInvalidDataError):
                compiled.encode([42, 7, 1000, 5])
        finally:
            store.close()

    def test_rejects_out_of_range_integers(self, tmpdir):
        store, ds = _make_dataset(tmpdir, index_data_size=16)
        try:
            signed = ds.compile_index_struct(">q")
            with pytest.raises(timslite.TmslInvalidDataError):
                signed.encode([I64_MIN - 1])
            unsigned = ds.compile_index_struct(">Q")
            with pytest.raises(timslite.TmslInvalidDataError):
                unsigned.encode([U64_MAX + 1])
            with pytest.raises(timslite.TmslInvalidDataError):
                unsigned.encode([-1])
        finally:
            store.close()

    def test_rejects_fractional_integer_input(self, tmpdir):
        store, ds = _make_dataset(tmpdir, index_data_size=4)
        try:
            compiled = ds.compile_index_struct(">I")
            with pytest.raises(timslite.TmslInvalidDataError):
                compiled.encode([1.5])
        finally:
            store.close()

    def test_rejects_integer_into_float_field(self, tmpdir):
        store, ds = _make_dataset(tmpdir, index_data_size=8)
        try:
            compiled = ds.compile_index_struct(">d")
            with pytest.raises(timslite.TmslInvalidDataError):
                compiled.encode([1])
        finally:
            store.close()

    def test_rejects_wrong_buffer_length(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            compiled = ds.compile_index_struct(">HBI")
            with pytest.raises(timslite.TmslInvalidDataError):
                compiled.decode(bytes(9))
            with pytest.raises(timslite.TmslInvalidDataError):
                compiled.decode(bytes(11))
        finally:
            store.close()

    def test_rejects_unsupported_format(self, tmpdir):
        store, ds = _make_dataset(tmpdir)
        try:
            with pytest.raises(timslite.TmslInvalidDataError):
                ds.compile_index_struct(">T")
            with pytest.raises(timslite.TmslInvalidDataError):
                ds.compile_index_struct(">Z")
        finally:
            store.close()

    def test_rejects_layout_wider_than_dataset(self, tmpdir):
        store, ds = _make_dataset(tmpdir, name="narrow", index_data_size=5)
        try:
            with pytest.raises(timslite.TmslInvalidDataError):
                ds.compile_index_struct(">HBI")
        finally:
            store.close()


def test_compiled_index_struct_exported_from_package():
    from timslite import CompiledIndexStruct

    assert CompiledIndexStruct is timslite.CompiledIndexStruct
    assert "CompiledIndexStruct" in timslite.__all__