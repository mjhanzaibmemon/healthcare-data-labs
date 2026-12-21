"""Apache Iceberg — a hands-on lab, on a local folder or on real Amazon S3.

Same layout as production: data files (Parquet) + Iceberg metadata, and a
catalog that points at the current metadata. In AWS the files are in S3, the
catalog is usually the Glue Data Catalog, and Athena runs the SQL. Here the
catalog is SQLite, and the files go to a temp folder or to the S3 path you give.
The table format is the same either way.

  python iceberg_lab.py                                   local temp folder
  python iceberg_lab.py --warehouse s3://BUCKET/iceberg   real S3 (EC2 instance role
                                                          or your AWS credentials)

What it shows (synthetic data only):
  1. Commits are snapshots — every append is a new snapshot; a half-written
     load is never visible (the commit is a pointer swap).
  2. The metadata tree: metadata.json → manifest list → manifests → data files.
  3. Time travel — query the table as it was before the latest loads.
  4. Schema evolution — add a column without rewriting any file.
  5. Row-level delete — a corrected report / a patient's data removed —
     and why old snapshots must then be expired.
  6. The small-files problem and compaction (what OPTIMIZE does in Athena).
"""
import os
import argparse
import shutil
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.types import StringType

TABLE = "radiology.studies"


def short_path(p):
    """pyiceberg + file URIs dislike spaces (e.g. C:\\Users\\FIRST LAST); use the 8.3 short path."""
    if " " not in p or os.name != "nt":
        return p
    import ctypes
    buf = ctypes.create_unicode_buffer(1024)
    ctypes.windll.kernel32.GetShortPathNameW(p, buf, 1024)
    return buf.value or p


def batch(start, n, day):
    base = datetime(2026, 12, day, 9, 0)
    mods = ["CT", "MR", "XR", "US"]
    return pa.table({
        "study_id": pa.array(range(start, start + n), pa.int64()),
        "patient_hash": pa.array([f"p{(start + i) % 5:03d}" for i in range(n)], pa.string()),
        "modality": pa.array([mods[(start + i) % 4] for i in range(n)], pa.string()),
        "tat_minutes": pa.array([20 + 7 * ((start + i) % 6) for i in range(n)], pa.int64()),
        "reported_at": pa.array([base + timedelta(minutes=13 * i) for i in range(n)], pa.timestamp("us")),
    })


def files_in(table):
    return len(table.inspect.files())


def rows(table, **kw):
    return len(table.scan(**kw).to_arrow())


def open_catalog(warehouse, catalog_db, region=None):
    props = {"uri": f"sqlite:///{Path(catalog_db).as_posix()}", "warehouse": warehouse}
    if warehouse.startswith("s3://"):
        # No keys here on purpose: pyarrow's S3 client uses the standard AWS
        # credential chain, so on EC2 it picks up the instance role.
        props["s3.region"] = region or os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-west-2"
    return SqlCatalog("lab", **props)


def run(catalog, say=print):
    """Runs the six steps and returns what each one measured (the tests check these)."""
    out = {}
    catalog.create_namespace_if_not_exists("radiology")
    if catalog.table_exists(TABLE):
        catalog.drop_table(TABLE)               # a re-run starts from an empty table
    t = catalog.create_table(TABLE, schema=batch(1, 1, 1).schema)
    say(f"created table {TABLE}  at {t.location()}")
    say("   (Athena: CREATE TABLE ... TBLPROPERTIES ('table_type'='ICEBERG'))")

    say("\n1) Three loads = three commits = three snapshots")
    for start, n, day in [(1, 4, 15), (5, 4, 16), (9, 3, 17)]:
        t.append(batch(start, n, day))
        t = catalog.load_table(TABLE)
        say(f"   appended {n} rows → snapshot {t.current_snapshot().snapshot_id}  "
            f"(rows now {rows(t)}, data files {files_in(t)})")
    snaps = [s.snapshot_id for s in t.metadata.snapshots]
    out["snapshots_after_loads"] = len(snaps)

    say("\n2) The metadata tree (this is what makes it a TABLE, not a folder of files)")
    say(f"   current metadata  {t.metadata_location}   ← the catalog points HERE")
    say(f"   older versions    {len(t.metadata.metadata_log)} metadata.json file(s) kept for history")
    snap = t.current_snapshot()
    say(f"   manifest list     {snap.manifest_list}   (one per snapshot)")
    manifests = snap.manifests(t.io)
    say(f"   manifests         {len(manifests)} file(s), each listing data files + column stats")
    out["manifests"] = len(manifests)

    say("\n3) Time travel — the table as of the FIRST snapshot")
    out["rows_first_snapshot"], out["rows_now"] = rows(t, snapshot_id=snaps[0]), rows(t)
    say(f"   rows then: {out['rows_first_snapshot']}  vs  rows now: {out['rows_now']}")
    say(f"   Athena: SELECT * FROM studies FOR VERSION AS OF {snaps[0]}")

    say("\n4) Schema evolution — add a column, no file is rewritten")
    files_before = files_in(t)
    with t.update_schema() as u:
        u.add_column("priority", StringType())
    t = catalog.load_table(TABLE)
    out["columns"] = [f.name for f in t.schema().fields]
    out["files_rewritten_by_schema_change"] = files_in(t) - files_before
    say(f"   columns: {out['columns']}")
    say("   old rows read 'priority' as null; columns are tracked by ID, so a rename can't misalign data")

    say("\n5) Row-level delete — a report retracted / a patient's data must go")
    before = rows(t)
    t.delete(delete_filter="study_id == 2")
    t = catalog.load_table(TABLE)
    out["rows_after_delete"] = rows(t)
    out["deleted_row_still_in_old_snapshot"] = t.scan(snapshot_id=snaps[-1]).to_arrow() \
        .column("study_id").to_pylist().count(2)
    say(f"   rows: {before} → {out['rows_after_delete']}")
    say(f"   …but time travel to an older snapshot still finds it: {out['deleted_row_still_in_old_snapshot']} row(s).")
    say("   So for a real deletion you must also EXPIRE old snapshots (Athena: VACUUM studies).")

    say("\n6) Small files — every load adds files; queries open each one")
    out["files_before_compaction"] = files_in(t)
    say(f"   data files now: {out['files_before_compaction']}  (a feed writing every 5 minutes makes ~288 a day)")
    t.overwrite(t.scan().to_arrow())            # rewrite everything into fresh, bigger files
    t = catalog.load_table(TABLE)
    out["files_after_compaction"], out["rows_after_compaction"] = files_in(t), rows(t)
    say(f"   after compaction: {out['files_after_compaction']} data file(s), same {out['rows_after_compaction']} rows")
    say("   Athena: OPTIMIZE studies REWRITE DATA USING BIN_PACK;  then VACUUM studies;")
    say("   Athena cost = TB scanned → partition pruning + select only the columns you need.")

    out["snapshots_total"] = len(t.metadata.snapshots)
    say(f"\nSnapshots in history: {out['snapshots_total']} — every step above is one you can roll back to.")
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--warehouse", help="s3://bucket/prefix to use real S3 (default: a local temp folder)")
    ap.add_argument("--region", help="AWS region of the bucket (default: AWS_REGION or us-west-2)")
    args = ap.parse_args()

    if args.warehouse:
        catalog_db = Path("iceberg_catalog.db").resolve()
        print(f"warehouse: {args.warehouse}   catalog: {catalog_db} (SQLite; Glue in production)")
        run(open_catalog(args.warehouse, catalog_db, args.region))
        print(f"\nThe table is still in {args.warehouse} — look at it in the S3 console.")
        return
    wh = Path(short_path(tempfile.mkdtemp(prefix="iceberg_lab_")))
    print(f"warehouse (stands in for s3://bucket/warehouse): {wh}")
    try:
        # A plain C:/... path, not a file:/// URI: pyiceberg turns file:///C:/x into
        # /C:/x, which Windows rejects (WinError 123).
        run(open_catalog(wh.as_posix(), wh / "catalog.db"))
    finally:
        shutil.rmtree(wh, ignore_errors=True)


if __name__ == "__main__":
    main()
