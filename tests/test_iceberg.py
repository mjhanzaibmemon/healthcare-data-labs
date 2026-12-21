import pytest

import iceberg_lab as lab


@pytest.fixture(scope="module")
def result(tmp_path_factory):
    wh = tmp_path_factory.mktemp("warehouse")
    catalog = lab.open_catalog(wh.as_posix(), wh / "catalog.db")
    return lab.run(catalog, say=lambda *a: None)


def test_each_load_is_one_snapshot(result):
    assert result["snapshots_after_loads"] == 3


def test_metadata_tree_has_manifests(result):
    assert result["manifests"] >= 1


def test_time_travel_sees_the_first_load_only(result):
    assert result["rows_first_snapshot"] == 4
    assert result["rows_now"] == 11


def test_adding_a_column_rewrites_no_data_file(result):
    assert result["columns"][-1] == "priority"
    assert result["files_rewritten_by_schema_change"] == 0


def test_delete_removes_the_row_but_old_snapshot_still_has_it(result):
    assert result["rows_after_delete"] == 10
    assert result["deleted_row_still_in_old_snapshot"] == 1


def test_compaction_reduces_files_and_keeps_every_row(result):
    assert result["files_after_compaction"] < result["files_before_compaction"]
    assert result["rows_after_compaction"] == 10


def test_rerun_starts_from_an_empty_table(tmp_path):
    catalog = lab.open_catalog(tmp_path.as_posix(), tmp_path / "catalog.db")
    lab.run(catalog, say=lambda *a: None)
    again = lab.run(catalog, say=lambda *a: None)
    assert again["rows_now"] == 11
