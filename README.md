# healthcare-data-labs

[![CI](https://github.com/mjhanzaibmemon/healthcare-data-labs/actions/workflows/ci.yml/badge.svg)](https://github.com/mjhanzaibmemon/healthcare-data-labs/actions/workflows/ci.yml)

Three small, runnable labs I built to get hands-on with the plumbing behind
healthcare data pipelines: how hospital systems hand messages over (HL7 v2 over
MLLP), how analytics tables on S3 behave (Apache Iceberg), and how data moves
from PostgreSQL into a lake in bronze, silver and gold layers. Synthetic test
data only — no real patients anywhere.

Each lab runs in under a minute and prints what happens at every step. The
tests check the behaviour that matters in production, and CI runs both on
every push.

## 1. HL7 v2 over MLLP — `hl7_lab.py`

An MLLP listener on a TCP socket and a "hospital" sender pushing real-shaped
messages: `ADT^A04` (patient registered), `ORM^O01` (CT order), `ORU^R01`
(radiology report).

| What it does | Why it matters |
|---|---|
| Parses MSH / PID / OBR / OBX and stores each message | HL7 v2 is pipe-delimited segments, not JSON over HTTP |
| ACKs every message: `MSA\|AA` on success, `MSA\|AE` on a broken one | An interface engine resends anything it doesn't see acknowledged |
| Stores idempotently on MSH-10 (message control ID) | Resends are normal; without this a resend duplicates data |
| Survives a malformed message on the same connection | One bad message must not take the feed down |
| Raises an alert when a feed goes silent with no error at all | Silence is the failure nobody notices until a report is missing |

The PostgreSQL version of the idempotent write is
`INSERT ... ON CONFLICT (control_id) DO NOTHING`; in AWS the silence check
becomes a CloudWatch alarm on "minutes since last message", per feed.

## 2. Apache Iceberg — `iceberg_lab.py`

An Iceberg table with a SQLite catalog, on a local folder or on real S3.

| Step | What you see |
|---|---|
| Snapshots | 3 loads → 3 snapshots; a half-written load is never visible |
| Metadata tree | metadata.json → manifest list → manifests → Parquet data files |
| Time travel | Query the table as of the first snapshot (4 rows vs 11 now) |
| Schema evolution | Add a column; no data file is rewritten |
| Row-level delete | The row is gone now, but old snapshots still hold it → expire them (`VACUUM`) |
| Small files | Frequent loads make many small files; compaction rewrites them (`OPTIMIZE`) |

## 3. PostgreSQL to bronze, silver, gold: `layers_lab.py`

A PostgreSQL table of radiology report messages, with the resends, corrections
and broken dates real feeds have, copied into three Iceberg layers.

| Layer | What is in it | What it is for |
|---|---|---|
| Bronze | Every message exactly as it arrived, append only | Silver and gold can always be rebuilt from it |
| Silver | One correct row per study, typed, patient id replaced by a keyed hash | Bad rows go to a rejects table, not to the bin |
| Gold | Turnaround time per day and modality | The small table a dashboard reads |

What the tests check:

- A second run with nothing new adds nothing, and a new day copies only that day.
- A crash between two chunks resumes with no gap and no duplicate. The bookmark
  is the highest `change_id` already in bronze, so it cannot disagree with the data.
- An original report resent *after* its correction does not replace the correction.
- PostgreSQL, bronze, silver and gold counts must add up, or the run stops.

Known limits, kept simple on purpose:

- It reads new rows by id. If several writers insert at once, a lower id can
  commit after a higher one and be missed; the count check then stops the run.
  Logical replication (CDC) avoids that, and this lab does not use it.
- Silver and gold are rebuilt in full. At real volume you would merge only the
  studies that changed.
- Bronze still holds the patient id, so in production it needs the tightest access.

## Run it

```bash
pip install -r requirements.txt
python hl7_lab.py
python iceberg_lab.py
pip install -r requirements-local-pg.txt   # only if you have no PostgreSQL
python layers_lab.py
pytest -v
```

### Iceberg on real S3 (from an EC2 instance)

The lab passes no keys: on EC2 it uses the instance role through the standard
AWS credential chain.

1. Create an S3 bucket in the instance's region.
2. Give the instance an IAM role allowed to `s3:ListBucket` on the bucket and
   `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` on `bucket/iceberg/*`.
3. Run:

```bash
python iceberg_lab.py --warehouse s3://YOUR-BUCKET/iceberg --region us-west-2
```

The table stays in the bucket afterwards, so you can open the `metadata/`
and `data/` folders in the S3 console. In production the catalog would be
the AWS Glue Data Catalog and Athena would run the SQL; the table format is
the same.

## Evidence

Raw output from real runs, committed as it came out:

- [`evidence/iceberg-on-s3-from-ec2.txt`](evidence/iceberg-on-s3-from-ec2.txt) — the Iceberg lab
  on an EC2 instance writing to S3 through an instance role, and the list of
  data and metadata files left in the bucket. Note the data folder still holds
  the pre-compaction files: until old snapshots are expired, S3 keeps (and
  bills for) every file a snapshot can still reach.
- [`evidence/hl7-on-ec2.txt`](evidence/hl7-on-ec2.txt) — the HL7 lab and the test suite on the
  same instance.
- [`evidence/layers-on-s3-from-ec2.txt`](evidence/layers-on-s3-from-ec2.txt): the layers lab on
  the same instance, from PostgreSQL in a container to four Iceberg tables on S3.

## Layout

```
hl7_lab.py            MLLP listener, ACKs, idempotent store, silence check
iceberg_lab.py        Iceberg walkthrough; --warehouse s3://... for real S3
layers_lab.py         PostgreSQL to bronze, silver, gold; --dsn, --warehouse
tests/                pytest: the behaviour above, asserted
.github/workflows/    CI: tests + all three labs on Python 3.12 and 3.13
```
