import os

import pytest

import layers_lab as lab
from iceberg_lab import open_catalog

ORDERED, REPORTED, LATER = "2026-12-01T09:00:00", "2026-12-01T10:00:00", "2026-12-01T11:00:00"


@pytest.fixture(scope="module")
def conn():
    if not os.getenv("DATABASE_URL"):
        pytest.importorskip("pixeltable_pgserver", reason="needs DATABASE_URL or requirements-local-pg.txt")
    with lab.postgres(os.getenv("DATABASE_URL")) as c:
        yield c


@pytest.fixture
def lake(conn, tmp_path):
    catalog = open_catalog(tmp_path.as_posix(), tmp_path / "catalog.db")
    lab.create_source(conn)
    lab.create_tables(catalog)
    return catalog


def msg(control="M1", study="S1", status="F", reported=REPORTED, modality="CT"):
    return (control, study, "MRN00001", modality, status, ORDERED, reported)


def silver(catalog):
    return lab.read(catalog, lab.SILVER).to_pylist()


def test_full_walkthrough_adds_up(conn, tmp_path):
    out = lab.run(conn, open_catalog(tmp_path.as_posix(), tmp_path / "catalog.db"), say=lambda *a: None)
    assert out["month"]["silver"] + out["month"]["rejected"] == 3000
    assert min(out["month"][k] for k in ("resends", "superseded", "rejected")) > 0
    assert out["again"]["new"] == 0
    assert out["again"]["bronze"] == out["month"]["bronze"]
    assert out["day"]["bronze"] == out["month"]["bronze"] + out["day"]["new"]


def test_bronze_keeps_everything_as_it_arrived(conn, lake):
    lab.insert_messages(conn, [msg(modality=" ct"), msg(modality=" ct")])
    lab.refresh(conn, lake)
    assert lab.read(lake, lab.BRONZE).column("modality").to_pylist() == [" ct", " ct"]
    assert [r["modality"] for r in silver(lake)] == ["CT"]


def test_original_resent_after_its_correction_does_not_win(conn, lake):
    lab.insert_messages(conn, [msg(), msg("M2", status="C", reported=LATER), msg()])
    lab.refresh(conn, lake)
    assert [(r["status"], r["tat_minutes"]) for r in silver(lake)] == [("C", 120)]


def test_correction_arriving_in_a_later_load_updates_gold(conn, lake):
    lab.insert_messages(conn, [msg()])
    lab.refresh(conn, lake)
    lab.insert_messages(conn, [msg("M2", status="C", reported=LATER)])
    assert lab.refresh(conn, lake)["new"] == 1
    gold = lab.read(lake, lab.GOLD).to_pylist()
    assert [(g["studies"], g["corrected"], g["avg_tat_minutes"]) for g in gold] == [(1, 1, 120.0)]


@pytest.mark.parametrize("bad", ["0000-00-00", "2026-12-01T08:00:00"])
def test_bad_rows_are_set_aside_not_lost(conn, lake, bad):
    lab.insert_messages(conn, [msg(), msg("M2", "S2", reported=bad)])
    lab.refresh(conn, lake)
    assert [r["study_id"] for r in silver(lake)] == ["S1"]
    assert lab.read(lake, lab.REJECTS).column("study_id").to_pylist() == ["S2"]


def test_patient_id_never_reaches_silver_or_gold(conn, lake):
    lab.insert_messages(conn, [msg()])
    lab.refresh(conn, lake)
    for table in (lab.SILVER, lab.REJECTS, lab.GOLD):
        assert "MRN00001" not in str(lab.read(lake, table).to_pylist())


class DropsOnSecondRead:
    """A connection that dies on the second chunk, after the first was committed."""

    def __init__(self, conn):
        self.conn, self.reads = conn, 0

    def execute(self, *args):
        self.reads += 1
        if self.reads == 2:
            raise ConnectionError("lost PostgreSQL")
        return self.conn.execute(*args)

    def commit(self):
        self.conn.commit()


def test_crash_between_chunks_resumes_without_gap_or_duplicate(conn, lake):
    lab.insert_messages(conn, [msg(f"M{i}", f"S{i}") for i in range(5)])
    with pytest.raises(ConnectionError):
        lab.load_bronze(DropsOnSecondRead(conn), lake, chunk=2)
    assert lab.read(lake, lab.BRONZE).num_rows == 2
    assert lab.load_bronze(conn, lake, chunk=2) == 3
    assert sorted(lab.read(lake, lab.BRONZE).column("change_id").to_pylist()) == [1, 2, 3, 4, 5]


def test_missing_bronze_rows_stop_the_run(conn, lake):
    lab.insert_messages(conn, [msg(), msg("M2", "S2")])
    lab.refresh(conn, lake)
    lake.load_table(lab.BRONZE).delete("change_id == 1")
    with pytest.raises(RuntimeError, match="bronze has 1"):
        lab.refresh(conn, lake)
