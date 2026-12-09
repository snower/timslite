"""Dataset dictionary tests: stable IDs, list order, sharing, lifecycle, read-only."""

import gc
import os

import pytest
import timslite


def _dict_path(root, name, dataset_type, dictionary):
    return os.path.join(root, name, dataset_type, "dictionary", dictionary)


class TestStableIds:
    def test_assigns_from_one_and_lists_by_id(self, tmpdir):
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("metrics", "raw")
            ds = store.open_dataset("metrics", "raw")
            dictionary = ds.open_dictionary("station")

            assert dictionary.key_identifier("北京北站") == 1
            assert dictionary.key_identifier("Shanghai West") == 2
            assert dictionary.key_identifier("广州南站") == 3
            # Existing keys never allocate a new ID.
            assert dictionary.key_identifier("北京北站") == 1
            # Ordered by numeric ID, not lexicographically.
            assert dictionary.list_keys() == ["北京北站", "Shanghai West", "广州南站"]

    def test_ids_and_order_survive_reopen(self, tmpdir):
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("metrics", "raw")
            ds = store.open_dataset("metrics", "raw")
            dictionary = ds.open_dictionary("station")
            dictionary.key_identifier("zeta")
            dictionary.key_identifier("alpha")
            dictionary.key_identifier("mike")
            assert dictionary.list_keys() == ["zeta", "alpha", "mike"]

        with timslite.Store.open(tmpdir) as store:
            ds = store.open_dataset("metrics", "raw")
            dictionary = ds.open_dictionary("station")
            assert dictionary.key_identifier("zeta") == 1
            assert dictionary.key_identifier("alpha") == 2
            assert dictionary.key_identifier("mike") == 3
            assert dictionary.list_keys() == ["zeta", "alpha", "mike"]

    def test_empty_dictionary_lists_empty_and_creates_file(self, tmpdir):
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("metrics", "raw")
            ds = store.open_dataset("metrics", "raw")
            dictionary = ds.open_dictionary("station")
            assert dictionary.list_keys() == []
            path = _dict_path(tmpdir, "metrics", "raw", "station")
            assert os.path.exists(path)
            assert os.path.getsize(path) == 0

    def test_embedded_nul_is_preserved(self, tmpdir):
        key = "north\x00west"
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("metrics", "raw")
            ds = store.open_dataset("metrics", "raw")
            dictionary = ds.open_dictionary("station")
            assert dictionary.key_identifier(key) == 1
            assert dictionary.list_keys() == [key]

        with timslite.Store.open(tmpdir) as store:
            ds = store.open_dataset("metrics", "raw")
            dictionary = ds.open_dictionary("station")
            assert dictionary.key_identifier(key) == 1
            assert dictionary.list_keys() == [key]


class TestSharedOwnership:
    def test_repeated_open_shares_state(self, tmpdir):
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("metrics", "raw")
            ds = store.open_dataset("metrics", "raw")
            first = ds.open_dictionary("station")
            second = ds.open_dictionary("station")

            assert first.key_identifier("north") == 1
            assert second.key_identifier("north") == 1
            assert second.key_identifier("south") == 2
            assert first.list_keys() == ["north", "south"]

    def test_dropping_one_handle_keeps_the_other_alive(self, tmpdir):
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("metrics", "raw")
            ds = store.open_dataset("metrics", "raw")
            first = ds.open_dictionary("station")
            second = ds.open_dictionary("station")
            assert first.key_identifier("north") == 1

            del first
            gc.collect()

            assert second.key_identifier("north") == 1
            assert second.key_identifier("south") == 2
            assert second.list_keys() == ["north", "south"]

    def test_reopened_dataset_handle_shares_registry_state(self, tmpdir):
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("metrics", "raw")
            first_ds = store.open_dataset("metrics", "raw")
            first = first_ds.open_dictionary("station")
            assert first.key_identifier("north") == 1

            second_ds = store.open_dataset("metrics", "raw")
            second = second_ds.open_dictionary("station")
            assert second.key_identifier("north") == 1
            assert second.key_identifier("south") == 2
            assert first.list_keys() == second.list_keys()


class TestLifecycle:
    def test_closing_store_invalidates_dictionary_handles(self, tmpdir):
        store = timslite.Store.open(tmpdir)
        store.create_dataset("metrics", "raw")
        ds = store.open_dataset("metrics", "raw")
        dictionary = ds.open_dictionary("station")
        assert dictionary.key_identifier("north") == 1

        store.close()

        with pytest.raises(timslite.TmslInvalidDataError):
            dictionary.key_identifier("north")
        with pytest.raises(timslite.TmslInvalidDataError):
            dictionary.list_keys()

        # A reopened dataset still reads the persisted mapping.
        with timslite.Store.open(tmpdir) as reopened:
            ds = reopened.open_dataset("metrics", "raw")
            assert ds.open_dictionary("station").key_identifier("north") == 1

    def test_invalid_dictionary_name_and_case_alias(self, tmpdir):
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("metrics", "raw")
            ds = store.open_dataset("metrics", "raw")

            with pytest.raises(timslite.TmslInvalidDataError):
                ds.open_dictionary("bad/name")
            with pytest.raises(timslite.TmslInvalidDataError):
                ds.open_dictionary("")

            ds.open_dictionary("station")
            with pytest.raises(timslite.TmslAlreadyExistsError):
                ds.open_dictionary("Station")

    def test_invalid_keys_raise_without_allocating(self, tmpdir):
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("metrics", "raw")
            ds = store.open_dataset("metrics", "raw")
            dictionary = ds.open_dictionary("station")

            for bad in ["", "a,b", "line\nbreak", "carriage\rreturn"]:
                with pytest.raises(timslite.TmslInvalidDataError):
                    dictionary.key_identifier(bad)
            assert dictionary.list_keys() == []


class TestReadOnly:
    def test_read_only_lookup_and_snapshot(self, tmpdir):
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("metrics", "raw")
            ds = store.open_dataset("metrics", "raw")
            dictionary = ds.open_dictionary("station")
            dictionary.key_identifier("north")
            dictionary.key_identifier("south")

        config = timslite.StoreConfig(read_only=True)
        with timslite.Store.open(tmpdir, config) as store:
            ds = store.open_dataset("metrics", "raw")
            dictionary = ds.open_dictionary("station")

            assert dictionary.key_identifier("north") == 1
            assert dictionary.list_keys() == ["north", "south"]
            # Unknown keys are not allocated in read-only mode.
            with pytest.raises(timslite.TmslNotFoundError):
                dictionary.key_identifier("east")
            assert dictionary.list_keys() == ["north", "south"]

    def test_read_only_missing_dictionary_is_not_created(self, tmpdir):
        with timslite.Store.open(tmpdir) as store:
            store.create_dataset("metrics", "raw")

        config = timslite.StoreConfig(read_only=True)
        with timslite.Store.open(tmpdir, config) as store:
            ds = store.open_dataset("metrics", "raw")
            with pytest.raises(timslite.TmslNotFoundError):
                ds.open_dictionary("absent")
            assert not os.path.exists(
                os.path.join(tmpdir, "metrics", "raw", "dictionary", "absent")
            )