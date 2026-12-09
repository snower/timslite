"""Configuration tests: StoreConfig fields, create_dataset kwargs."""

import pytest
import timslite


class TestConfig:
    def test_store_config_defaults(self):
        """All default values are correct."""
        config = timslite.StoreConfig.default()
        assert config.flush_interval == 15
        assert config.idle_timeout == 1800
        assert config.data_segment_size == 67108864
        assert config.index_segment_size == 16777216
        assert config.initial_data_segment_size == 262144
        assert config.initial_index_segment_size == 16384
        assert config.compress_level == 6
        assert config.cache_max_memory == 268435456
        assert config.cache_idle_timeout == 1800
        assert config.retention_check_hour == 0
        assert config.enable_background_thread is True
        assert config.enable_journal is True
        assert config.read_only is None

    def test_store_config_constructor_defaults_match_rust_defaults(self):
        """StoreConfig() defaults match StoreConfig.default()."""
        config = timslite.StoreConfig()
        assert config.flush_interval == 15
        assert config.idle_timeout == 1800
        assert config.index_segment_size == 16777216
        assert config.initial_index_segment_size == 16384
        assert config.enable_background_thread is True
        assert config.enable_journal is True
        assert config.read_only is None

    def test_store_config_custom(self):
        """Custom config sets all fields including retention_check_hour and enable_background_thread."""
        config = timslite.StoreConfig(
            flush_interval=300,
            idle_timeout=900,
            data_segment_size=128 * 1024 * 1024,
            index_segment_size=8 * 1024 * 1024,
            initial_data_segment_size=512 * 1024,
            initial_index_segment_size=8192,
            compress_level=9,
            cache_max_memory=512 * 1024 * 1024,
            cache_idle_timeout=600,
            retention_check_hour=3,
            enable_background_thread=False,
            enable_journal=False,
            read_only=True,
        )
        assert config.flush_interval == 300
        assert config.idle_timeout == 900
        assert config.data_segment_size == 128 * 1024 * 1024
        assert config.index_segment_size == 8 * 1024 * 1024
        assert config.initial_data_segment_size == 512 * 1024
        assert config.initial_index_segment_size == 8192
        assert config.compress_level == 9
        assert config.cache_max_memory == 512 * 1024 * 1024
        assert config.cache_idle_timeout == 600
        assert config.retention_check_hour == 3
        assert config.enable_background_thread is False
        assert config.enable_journal is False
        assert config.read_only is True

    def test_store_config_read_only_tristate(self):
        """read_only accepts None, False, and True."""
        assert timslite.StoreConfig(read_only=None).read_only is None
        assert timslite.StoreConfig(read_only=False).read_only is False
        assert timslite.StoreConfig(read_only=True).read_only is True

    def test_create_dataset_with_kwargs(self, tmpdir):
        """create_dataset kwargs override store defaults."""
        config = timslite.StoreConfig(compress_level=3)
        with timslite.Store.open(tmpdir, config=config) as store:
            store.create_dataset("k", "data", compress_level=9, data_segment_size=1024 * 1024)
            ds = store.open_dataset("k", "data")
            ds.write(1, b"test")

    def test_create_dataset_uses_store_defaults(self, tmpdir):
        """Not passing kwargs uses store config defaults."""
        config = timslite.StoreConfig(compress_level=9, cache_max_memory=0)
        with timslite.Store.open(tmpdir, config=config) as store:
            store.create_dataset("d", "data")
            ds = store.open_dataset("d", "data")
            ds.write(1, b"default_compress")

    def test_index_continuous_kwarg(self, tmpdir):
        """index_continuous=True enables continuous mode with logical gap."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("seq", "data", index_continuous=True)
            ds = store.open_dataset("seq", "data")
            ds.write(100, b"first")
            ds.write(200, b"last")
            ds.write(150, b"middle")  # fills gap within segment range
            results = ds.query_all(1, 300)
            assert len(results) == 3

    def test_create_dataset_default_disables_journal(self, tmpdir):
        """Dataset-level journal recording is disabled by default."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("quiet", "data")
            inspect = store.inspect_dataset("quiet", "data")
            assert inspect.info.enable_journal is False
            assert inspect.state.has_journal is False

            ds = store.open_dataset("quiet", "data")
            ds.write(1, b"quiet")
            store.drop_dataset("quiet", "data")
            assert store.journal_query(1, 100) == []

    def test_timestamp_units_per_seconds_defaults_to_zero(self, tmpdir):
        """Immutable u64 setting defaults to 0 (legacy retention)."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("legacy", "data")
            inspect = store.inspect_dataset("legacy", "data")
            assert inspect.info.timestamp_units_per_seconds == 0

    def test_timestamp_units_per_seconds_kwarg_roundtrip(self, tmpdir):
        """create_dataset timestamp_units_per_seconds persists and inspect returns it."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("scale", "data", timestamp_units_per_seconds=1_000_000)
            inspect = store.inspect_dataset("scale", "data")
            assert inspect.info.timestamp_units_per_seconds == 1_000_000

    def test_index_data_size_defaults_to_zero(self, tmpdir):
        """Immutable creation-only index data size defaults to 0."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("compact-default", "data")
            inspect = store.inspect_dataset("compact-default", "data")
            assert inspect.info.index_data_size == 0

    def test_index_data_size_kwarg_roundtrip(self, tmpdir):
        """create_dataset index_data_size persists for 3 and 16 bytes."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("compact-three", "data", index_data_size=3)
            store.create_dataset("compact-sixteen", "data", index_data_size=16)
            assert store.inspect_dataset("compact-three", "data").info.index_data_size == 3
            assert store.inspect_dataset("compact-sixteen", "data").info.index_data_size == 16

    def test_index_reserved_size_default_sparse_backfill_ordered_queries(self, tmpdir):
        """Default sparse reserve allows out-of-order backfill with ordered iterators."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("sparse-backfill", "data")
            ds = store.open_dataset("sparse-backfill", "data")
            ds.write(100, b"a")
            ds.write(150, b"ccc")
            ds.write(120, b"bb")  # sparse out-of-order backfill

            assert ds.read(120) == (120, b"bb")
            assert list(ds.query(1, 200)) == [
                (100, b"a"),
                (120, b"bb"),
                (150, b"ccc"),
            ]
            assert list(ds.query_length(1, 200)) == [
                (100, 1),
                (120, 2),
                (150, 3),
            ]

    def test_index_reserved_size_explicit_zero_reverse_cursor_growth(self, tmpdir):
        """A full segment grows without changing its key or breaking live iterators."""
        import os

        config = timslite.StoreConfig(
            enable_background_thread=False,
            enable_journal=False,
        )
        with timslite.Store.open(tmpdir, config) as store:
            store.create_dataset(
                "sparse-growth",
                "data",
                index_segment_size=208,
                initial_index_segment_size=208,
                index_reserved_size=0,
            )
            ds = store.open_dataset("sparse-growth", "data")
            for ts in [100, 110, 130, 140, 150]:
                ds.write(ts, b"seed")

            index_dir = os.path.join(ds.data_dir, "index")
            before = sorted(name for name in os.listdir(index_dir) if name.isdigit())
            assert len(before) == 1
            index_path = os.path.join(index_dir, before[0])
            assert os.path.getsize(index_path) == 208

            records = ds.query(100, 150)
            records.reverse()
            lengths = ds.query_length(100, 150)
            lengths.reverse()
            assert next(records)[0] == 150
            assert next(lengths)[0] == 150

            # With no reserve, the full segment grows by the minimum 16 slots.
            ds.write(120, b"backfill")

            after = sorted(name for name in os.listdir(index_dir) if name.isdigit())
            assert after == before
            assert os.path.getsize(index_path) == 208 + 16 * 16

            expected = [140, 130, 120, 110, 100]
            assert [next(records)[0] for _ in range(5)] == expected
            assert [next(lengths)[0] for _ in range(5)] == expected
            assert list(records) == []
            assert list(lengths) == []

    def test_index_reserved_size_rejects_continuous_nonzero(self, tmpdir):
        """Continuous index mode rejects an explicit non-zero reserve."""
        with timslite.Store.open(tmpdir) as store:
            with pytest.raises(timslite.TmslInvalidDataError):
                store.create_dataset(
                    "continuous-reserved",
                    "data",
                    index_continuous=True,
                    index_reserved_size=1024,
                )

    def test_index_reserved_size_zero_allowed_in_continuous_mode(self, tmpdir):
        """Continuous index mode accepts explicit zero reserve."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset(
                "continuous-zero",
                "data",
                index_continuous=True,
                index_reserved_size=0,
            )
            ds = store.open_dataset("continuous-zero", "data")
            ds.write(100, b"a")
            ds.write(200, b"b")
            assert list(ds.query(1, 300)) == [(100, b"a"), (200, b"b")]

    def test_create_dataset_enable_journal_true(self, tmpdir):
        """Dataset-level enable_journal=True records this dataset's records."""
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("loud", "data", enable_journal=True)
            inspect = store.inspect_dataset("loud", "data")
            assert inspect.info.enable_journal is True

            ds = store.open_dataset("loud", "data")
            ds.write(1, b"loud")
            assert len(store.journal_query(1, 100)) == 2
