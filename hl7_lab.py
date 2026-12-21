"""HL7 v2 over MLLP — a hands-on lab you can run in under a minute.

What it shows, step by step, with synthetic test data only (no real patients):
  1. An MLLP listener on a TCP socket (HL7 v2 does not run over HTTP).
  2. A "hospital" sender pushing three real-shaped messages:
       ADT^A04 patient registered · ORM^O01 CT order · ORU^R01 the radiology report
  3. Parsing segments and fields: MSH, PID, OBR, OBX — and ACKs back (MSA|AA).
  4. The sender RESENDS the report because "the ACK got lost" — the write is
     idempotent on MSH-10 (message control ID), so nothing is duplicated.
  5. A broken message gets MSA|AE instead of crashing the listener.
  6. A staleness check: the feed goes quiet, no error anywhere — and the check
     still raises an alert. Silence is the failure mode that matters.

  python hl7_lab.py

SQLite keeps it zero-setup; the PostgreSQL equivalent of the idempotent write is
  INSERT ... ON CONFLICT (control_id) DO NOTHING
"""
import sqlite3
import socket
import socketserver
import threading
import time
from datetime import datetime

SB, EB, CR = b"\x0b", b"\x1c", b"\x0d"          # MLLP: <VT> message <FS><CR>
STALE_AFTER = 3.0                                # seconds; in production per feed, e.g. 15 minutes

DB = sqlite3.connect(":memory:", check_same_thread=False)
DB_LOCK = threading.Lock()
DB.executescript("""
CREATE TABLE messages (
    control_id   TEXT PRIMARY KEY,       -- MSH-10: unique per message → natural key
    msg_type     TEXT,                   -- MSH-9, e.g. ORU^R01
    facility     TEXT,                   -- MSH-4 sending facility
    patient_mrn  TEXT,                   -- PID-3
    order_id     TEXT,                   -- OBR-2 / ORC-2
    procedure    TEXT,                   -- OBR-4
    report_text  TEXT,                   -- OBX-5 (for ORU)
    received_at  TEXT
);
CREATE TABLE feed_heartbeat (facility TEXT PRIMARY KEY, last_seen REAL);
""")


def frame(msg):
    return SB + msg.encode("utf-8") + EB + CR


def parse(raw):
    """HL7 v2: segments split by CR, fields by '|', components by '^'."""
    segs = {}
    for line in raw.replace("\n", "\r").split("\r"):
        if line.strip():
            fields = line.split("|")
            segs.setdefault(fields[0], []).append(fields)
    if "MSH" not in segs:
        raise ValueError("no MSH segment")
    msh = segs["MSH"][0]
    # MSH is special: MSH-1 is the field separator itself, so MSH-n is index n-1.
    out = {"facility": msh[3], "msg_type": msh[8], "control_id": msh[9]}
    if not out["control_id"]:
        raise ValueError("MSH-10 control ID missing")
    pid = segs.get("PID", [[]])[0]
    out["patient_mrn"] = pid[3].split("^")[0] if len(pid) > 3 else ""
    obr = segs.get("OBR", [[]])[0]
    out["order_id"] = obr[2] if len(obr) > 2 else ""
    out["procedure"] = obr[4].split("^")[1] if len(obr) > 4 and "^" in obr[4] else ""
    out["report_text"] = " ".join(o[5] for o in segs.get("OBX", []) if len(o) > 5)
    return out


def ack(raw, code, text=""):
    try:
        msh = raw.split("\r")[0].split("|")
        ctrl, trig = msh[9], msh[8].split("^")[1] if "^" in msh[8] else ""
    except Exception:
        ctrl, trig = "UNKNOWN", ""
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    return (f"MSH|^~\\&|LABRECV|LABSITE|RIS|HOSP|{ts}||ACK^{trig}|ACK{ctrl}|P|2.5.1\r"
            f"MSA|{code}|{ctrl}|{text}")


class MLLPHandler(socketserver.BaseRequestHandler):
    def handle(self):
        buf = b""
        while True:
            chunk = self.request.recv(4096)
            if not chunk:
                return
            buf += chunk
            while EB + CR in buf:
                block, buf = buf.split(EB + CR, 1)
                raw = block.lstrip(SB).decode("utf-8", "replace")
                try:
                    m = parse(raw)
                    with DB_LOCK:
                        cur = DB.execute(
                            "INSERT OR IGNORE INTO messages VALUES (?,?,?,?,?,?,?,?)",
                            (m["control_id"], m["msg_type"], m["facility"], m["patient_mrn"],
                             m["order_id"], m["procedure"], m["report_text"], datetime.now().isoformat()))
                        DB.execute("INSERT INTO feed_heartbeat VALUES (?, ?) ON CONFLICT(facility) "
                                   "DO UPDATE SET last_seen = excluded.last_seen", (m["facility"], time.time()))
                        DB.commit()
                    new = cur.rowcount == 1
                    print(f"   listener: {m['msg_type']:<8} ctrl={m['control_id']}  "
                          f"{'stored' if new else 'DUPLICATE — already stored, ignored'}  → ACK AA")
                    reply = ack(raw, "AA")
                except Exception as e:
                    print(f"   listener: could not parse ({e}) → ACK AE (sender knows, nothing crashed)")
                    reply = ack(raw, "AE", str(e)[:60])
                self.request.sendall(frame(reply))


def send(sock, msg, label):
    print(f"\n→ hospital sends {label}")
    sock.sendall(frame(msg))
    data = b""
    while EB + CR not in data:
        data += sock.recv(4096)
    msa = [s for s in data.strip(SB + EB + CR).decode().split("\r") if s.startswith("MSA")][0]
    print(f"← ACK received: {msa}")


def feed_states(now=None, stale_after=STALE_AFTER):
    """{facility: (seconds_quiet, is_stale)} — the check a CloudWatch alarm would run."""
    now = time.time() if now is None else now
    with DB_LOCK:
        rows = DB.execute("SELECT facility, last_seen FROM feed_heartbeat").fetchall()
    return {f: (now - last, now - last > stale_after) for f, last in rows}


def reset_db():
    with DB_LOCK:
        DB.execute("DELETE FROM messages")
        DB.execute("DELETE FROM feed_heartbeat")
        DB.commit()


def staleness_check():
    for facility, (quiet, stale) in feed_states().items():
        state = "ALERT — feed is silent" if stale else "ok"
        print(f"   staleness: {facility} last message {quiet:.1f}s ago → {state}")


TS = datetime.now().strftime("%Y%m%d%H%M%S")
HEAD = "MSH|^~\\&|RIS|NORTHSIDE|LABRECV|LABSITE|" + TS + "||{type}|{ctrl}|P|2.5.1"
PID = "PID|1||TEST1001^^^NORTHSIDE^MR||TEST^PATIENT^ONE||19800101|F"
ADT = "\r".join([HEAD.format(type="ADT^A04", ctrl="MSG0001"), "EVN|A04|" + TS, PID])
ORM = "\r".join([HEAD.format(type="ORM^O01", ctrl="MSG0002"), PID, "ORC|NW|ORD555",
                 "OBR|1|ORD555||71250^CT CHEST WITHOUT CONTRAST^CPT|||" + TS])
ORU = "\r".join([HEAD.format(type="ORU^R01", ctrl="MSG0003"), PID,
                 "OBR|1|ORD555||71250^CT CHEST WITHOUT CONTRAST^CPT|||" + TS + "|||||||||||||||F",
                 "OBX|1|TX|IMPRESSION^Impression||No acute cardiopulmonary abnormality.||||||F"])
BROKEN = "PID|1||NOHEADER"


def main():
    server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), MLLPHandler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"MLLP listener on 127.0.0.1:{port}  (real ones usually use 2575 or a vendor port)")

    with socket.create_connection(("127.0.0.1", port)) as s:
        send(s, ADT, "ADT^A04 — patient registered (demographics)")
        send(s, ORM, "ORM^O01 — imaging order: CT chest")
        send(s, ORU, "ORU^R01 — the radiology report (OBX-5 holds the text)")
        send(s, ORU, "ORU^R01 AGAIN — the engine never saw our ACK, so it resends")
        send(s, BROKEN, "a broken message with no MSH header")

    with DB_LOCK:
        rows = DB.execute("SELECT control_id, msg_type, patient_mrn, order_id, procedure, report_text "
                          "FROM messages ORDER BY control_id").fetchall()
    print(f"\nStored rows: {len(rows)}  (4 valid sends, 1 was a resend → 3 rows, no duplicate)")
    for r in rows:
        print("  ", r)

    print("\nFeed is live:")
    staleness_check()
    print(f"\n…the hospital stops sending. No error, no disconnect — just silence ({STALE_AFTER + 1:.0f}s)…")
    time.sleep(STALE_AFTER + 1)
    staleness_check()
    server.shutdown()
    print("\nWhat to remember: idempotent on MSH-10, ACK every message (AA / AE), and alert on silence —")
    print("not only on errors. In production the alert is a CloudWatch alarm on 'minutes since last message' per feed.")


if __name__ == "__main__":
    main()
