"""PostgreSQL → data lake in three layers: bronze, silver, gold (Apache Iceberg).

  python layers_lab.py                                    starts a throwaway PostgreSQL
  python layers_lab.py --dsn postgresql://...             use your own PostgreSQL
  python layers_lab.py --warehouse s3://BUCKET/layers     write the tables to real S3

Synthetic data only. The source table is a log of radiology report messages with
the problems real feeds have: resends, corrected reports and broken timestamps.

  bronze  every message exactly as it arrived, append only
  silver  one correct row per study: resends dropped, newest correction wins,
          types fixed, patient id replaced by a keyed hash, bad rows set aside
  gold    the small table a report reads: turnaround time per day and modality
"""
import argparse
import contextlib
import hashlib
import hmac
import os
import random
import shutil
import tempfile
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
import pyarrow as pa
from pyiceberg.expressions import GreaterThan

from iceberg_lab import open_catalog, short_path

BRONZE, SILVER, REJECTS, GOLD = (
    "lake.bronze_reports", "lake.silver_reports", "lake.silver_rejects", "lake.gold_turnaround")

# Lab-only fallback. A plain hash of a patient number can be reversed by hashing
# every possible number, so the key matters: in production it is a managed secret.
HASH_KEY = os.getenv("PATIENT_HASH_KEY", "lab-only-key").encode()

SOURCE_COLUMNS = ["change_id", "control_id", "study_id", "patient_id",
                  "modality", "status", "ordered_at", "reported_at"]

BRONZE_SCHEMA = pa.schema(
    [("change_id", pa.int64())] + [(c, pa.string()) for c in SOURCE_COLUMNS[1:]]
    + [("loaded_at", pa.timestamp("us"))])
SILVER_SCHEMA = pa.schema([
    ("study_id", pa.string()), ("patient_hash", pa.string()), ("modality", pa.string()),
    ("status", pa.string()), ("ordered_at", pa.timestamp("us")), ("reported_at", pa.timestamp("us")),
    ("tat_minutes", pa.int64()), ("change_id", pa.int64())])
REJECTS_SCHEMA = pa.schema([
    ("change_id", pa.int64()), ("study_id", pa.string()), ("reason", pa.string())])
GOLD_SCHEMA = pa.schema([
    ("report_date", pa.date32()), ("modality", pa.string()), ("studies", pa.int64()),
    ("corrected", pa.int64()), ("avg_tat_minutes", pa.float64()), ("max_tat_minutes", pa.int64())])


# ── source: PostgreSQL ──────────────────────────────────────────────────────

def create_source(conn):
    """Everything lives in the schema layers_lab, the only thing this lab drops."""
    conn.execute("DROP SCHEMA IF EXISTS layers_lab CASCADE")
    conn.execute("CREATE SCHEMA layers_lab")
    conn.execute("""
        CREATE TABLE layers_lab.report_messages (
            change_id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            control_id  text NOT NULL,      -- HL7 MSH-10; a resend repeats it
            study_id    text NOT NULL,
            patient_id  text NOT NULL,
            modality    text NOT NULL,
            status      text NOT NULL,      -- F = final, C = corrected
            ordered_at  text NOT NULL,      -- text on purpose: feeds send bad dates
            reported_at text NOT NULL)""")
    conn.commit()


def insert_messages(conn, messages):
    cols = SOURCE_COLUMNS[1:]
    with conn.cursor() as cur:
        cur.executemany(
            f"INSERT INTO layers_lab.report_messages ({', '.join(cols)}) "
            f"VALUES ({', '.join(['%s'] * len(cols))})", messages)
    conn.commit()


def make_messages(first_day, days, per_day, seed):
    """Same seed, same messages. About 5% resends, 4% corrections, 1% bad dates."""
    rng, out = random.Random(seed), []
    for d in range(days):
        for i in range(per_day):
            day = first_day + timedelta(days=d)
            study = f"S{day:%Y%m%d}{i:04d}"
            ordered = day + timedelta(minutes=rng.randrange(0, 20 * 60))
            reported = ordered + timedelta(minutes=rng.randrange(15, 180))
            bad = rng.random() < 0.01
            original = (f"M{study}", study, f"MRN{rng.randrange(1, 400):05d}",
                        rng.choice([" ct", "CT", "MR", "XR", "US"]), "F", ordered.isoformat(),
                        "0000-00-00" if bad else reported.isoformat())
            out.append(original)
            if not bad and rng.random() < 0.04:
                fixed = reported + timedelta(minutes=rng.randrange(5, 60))
                out.append((f"M{study}C", *original[1:4], "C", original[5], fixed.isoformat()))
            if rng.random() < 0.05:
                out.append(original)        # resent, possibly AFTER its correction
    return out


# ── the three layers ────────────────────────────────────────────────────────

def create_tables(catalog):
    catalog.create_namespace_if_not_exists("lake")
    for name, schema in [(BRONZE, BRONZE_SCHEMA), (SILVER, SILVER_SCHEMA),
                         (REJECTS, REJECTS_SCHEMA), (GOLD, GOLD_SCHEMA)]:
        if catalog.table_exists(name):
            catalog.drop_table(name)
        catalog.create_table(name, schema=schema)


def read(catalog, name):
    return catalog.load_table(name).scan().to_arrow()


def replace(catalog, name, rows, schema):
    """Swap a table's whole content in one commit (append when it is still empty)."""
    table, data = catalog.load_table(name), pa.Table.from_pylist(rows, schema=schema)
    write = table.overwrite if table.scan().count() else table.append
    write(data)


def last_loaded(catalog):
    """The bookmark is the highest change_id already in bronze. It is not stored
    anywhere else, so data and bookmark can never disagree after a crash."""
    ids = catalog.load_table(BRONZE).scan(
        row_filter=GreaterThan("change_id", 0), selected_fields=("change_id",)).to_arrow()
    return max(ids.column("change_id").to_pylist(), default=0)


def load_bronze(conn, catalog, chunk=5000):
    """Copy only what is new. Each chunk is one atomic Iceberg commit."""
    total, bookmark = 0, last_loaded(catalog)
    table = catalog.load_table(BRONZE)
    while True:
        rows = conn.execute(
            f"SELECT {', '.join(SOURCE_COLUMNS)} FROM layers_lab.report_messages "
            "WHERE change_id > %s ORDER BY change_id LIMIT %s", (bookmark, chunk)).fetchall()
        conn.commit()
        if not rows:
            return total
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        table.append(pa.Table.from_pylist(
            [dict(zip(SOURCE_COLUMNS, r), loaded_at=now) for r in rows], schema=BRONZE_SCHEMA))
        total, bookmark = total + len(rows), rows[-1][0]


def patient_hash(patient_id):
    return hmac.new(HASH_KEY, patient_id.encode(), hashlib.sha256).hexdigest()[:16]


def build_silver(catalog):
    """Rebuilt from bronze every time, so a bug fix here is just a re-run."""
    seen, best, rejects = set(), {}, []
    counts = {"resends": 0, "superseded": 0, "rejected": 0}
    bronze = read(catalog, BRONZE).drop_columns(["loaded_at"]).to_pylist()
    for m in sorted(bronze, key=lambda r: r["change_id"]):
        # Resends go first. If "newest row wins" ran alone, an original resent
        # after its correction would quietly put the wrong report back.
        if m["control_id"] in seen:
            counts["resends"] += 1
            continue
        seen.add(m["control_id"])
        try:
            ordered = datetime.fromisoformat(m["ordered_at"])
            reported = datetime.fromisoformat(m["reported_at"])
            if reported < ordered:
                raise ValueError("reported before it was ordered")
        except ValueError as e:
            counts["rejected"] += 1
            rejects.append({"change_id": m["change_id"], "study_id": m["study_id"], "reason": str(e)})
            continue
        if m["study_id"] in best:
            counts["superseded"] += 1
        best[m["study_id"]] = {
            "study_id": m["study_id"], "patient_hash": patient_hash(m["patient_id"]),
            "modality": m["modality"].strip().upper(), "status": m["status"],
            "ordered_at": ordered, "reported_at": reported,
            "tat_minutes": int((reported - ordered).total_seconds() // 60),
            "change_id": m["change_id"]}
    replace(catalog, SILVER, list(best.values()), SILVER_SCHEMA)
    replace(catalog, REJECTS, rejects, REJECTS_SCHEMA)
    return counts


def build_gold(catalog):
    groups = defaultdict(list)
    for r in read(catalog, SILVER).to_pylist():
        groups[r["reported_at"].date(), r["modality"]].append(r)
    gold = []
    for (day, modality), rs in sorted(groups.items()):
        tats = [r["tat_minutes"] for r in rs]
        gold.append({"report_date": day, "modality": modality, "studies": len(rs),
                     "corrected": sum(r["status"] == "C" for r in rs),
                     "avg_tat_minutes": round(sum(tats) / len(tats), 1), "max_tat_minutes": max(tats)})
    replace(catalog, GOLD, gold, GOLD_SCHEMA)


def check(conn, catalog, counts):
    """Every source row must be accounted for. Raises instead of publishing a wrong total."""
    source = conn.execute("SELECT count(*) FROM layers_lab.report_messages").fetchone()[0]
    conn.commit()
    bronze, silver = read(catalog, BRONZE).num_rows, read(catalog, SILVER).num_rows
    gold = read(catalog, GOLD)
    in_gold = sum(gold.column("studies").to_pylist())
    if source != bronze:
        raise RuntimeError(f"bronze has {bronze} rows, PostgreSQL has {source}")
    if bronze != silver + sum(counts.values()):
        raise RuntimeError(f"bronze {bronze} != silver {silver} + dropped {counts}")
    if in_gold != silver:
        raise RuntimeError(f"gold counts {in_gold} studies, silver has {silver}")
    return {"source": source, "bronze": bronze, "silver": silver, "gold": gold.num_rows, **counts}


def refresh(conn, catalog):
    new = load_bronze(conn, catalog)
    counts = build_silver(catalog)
    build_gold(catalog)
    return {"new": new, **check(conn, catalog, counts)}


# ── walkthrough ─────────────────────────────────────────────────────────────

def size_kb(catalog, name):
    return sum(catalog.load_table(name).inspect.files().column("file_size_in_bytes").to_pylist()) / 1024


def run(conn, catalog, say=print):
    create_source(conn)
    create_tables(catalog)

    say("1) First load: 30 days of report messages from PostgreSQL")
    insert_messages(conn, make_messages(datetime(2026, 11, 1), 30, 100, seed=1))
    month = refresh(conn, catalog)
    say(f"   PostgreSQL {month['source']} -> bronze {month['bronze']} -> silver {month['silver']} -> gold {month['gold']}")
    say(f"   left out of silver: {month['resends']} resends, {month['superseded']} replaced by a correction, "
        f"{month['rejected']} bad dates (kept in {REJECTS})")
    for name in (BRONZE, SILVER, GOLD):
        say(f"   {name:<22} {size_kb(catalog, name):7.1f} KB")

    say("\n2) Run it again with nothing new: nothing is doubled")
    again = refresh(conn, catalog)
    say(f"   new rows {again['new']}, bronze still {again['bronze']}, silver still {again['silver']}")

    say("\n3) One more day arrives: only that day is copied")
    insert_messages(conn, make_messages(datetime(2026, 12, 1), 1, 100, seed=2))
    day = refresh(conn, catalog)
    say(f"   new rows {day['new']}, bronze {day['bronze']}, silver {day['silver']}, gold {day['gold']}")

    say("\n4) Gold, the table a dashboard reads (last day)")
    gold = read(catalog, GOLD).to_pylist()
    last = max(r["report_date"] for r in gold)
    for r in (r for r in gold if r["report_date"] == last):
        say(f"   {r['report_date']}  {r['modality']}  {r['studies']:>3} studies  "
            f"avg {r['avg_tat_minutes']:>5} min  max {r['max_tat_minutes']} min  corrected {r['corrected']}")
    say("\nEvery source row is accounted for in each refresh; a mismatch stops the run.")
    return {"month": month, "again": again, "day": day}


@contextlib.contextmanager
def postgres(dsn=None):
    """Your PostgreSQL if a DSN is given, otherwise a throwaway local one."""
    if dsn:
        with psycopg.connect(dsn) as conn:
            yield conn
        return
    try:
        import pixeltable_pgserver as pgserver
    except ImportError:
        raise SystemExit("No PostgreSQL given. Use --dsn, or: pip install -r requirements-local-pg.txt")
    data = short_path(tempfile.mkdtemp(prefix="layers_pg_"))
    server = pgserver.get_server(data, cleanup_mode="stop")
    try:
        with psycopg.connect(server.get_uri()) as conn:
            yield conn
    finally:
        server.cleanup()
        shutil.rmtree(data, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dsn", default=os.getenv("DATABASE_URL"),
                    help="PostgreSQL to use; the lab drops and recreates its own schema, layers_lab")
    ap.add_argument("--warehouse", help="s3://bucket/prefix to use real S3 (default: a local temp folder)")
    ap.add_argument("--region", help="AWS region of the bucket")
    args = ap.parse_args()
    tmp = Path(short_path(tempfile.mkdtemp(prefix="layers_lab_")))
    try:
        catalog = (open_catalog(args.warehouse, Path("layers_catalog.db").resolve(), args.region)
                   if args.warehouse else open_catalog(tmp.as_posix(), tmp / "catalog.db"))
        try:
            with postgres(args.dsn) as conn:
                run(conn, catalog)
        finally:
            catalog.engine.dispose()    # Windows cannot delete the folder while the file is open
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
