import socket
import socketserver
import threading
import time

import pytest

import hl7_lab as lab


@pytest.fixture()
def listener():
    lab.reset_db()
    server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), lab.MLLPHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    sock = socket.create_connection(server.server_address)
    yield sock
    sock.close()
    server.shutdown()
    server.server_close()


def send(sock, msg):
    sock.sendall(lab.frame(msg))
    data = b""
    while lab.EB + lab.CR not in data:
        data += sock.recv(4096)
    return [s for s in data.strip(lab.SB + lab.EB + lab.CR).decode().split("\r") if s.startswith("MSA")][0]


def stored():
    with lab.DB_LOCK:
        return lab.DB.execute("SELECT control_id, msg_type, report_text FROM messages ORDER BY control_id").fetchall()


def test_parse_reads_msh_pid_obr_obx():
    m = lab.parse(lab.ORU)
    assert m["msg_type"] == "ORU^R01"
    assert m["control_id"] == "MSG0003"
    assert m["facility"] == "NORTHSIDE"
    assert m["patient_mrn"] == "TEST1001"
    assert m["order_id"] == "ORD555"
    assert m["procedure"] == "CT CHEST WITHOUT CONTRAST"
    assert m["report_text"] == "No acute cardiopulmonary abnormality."


def test_parse_rejects_message_without_msh():
    with pytest.raises(ValueError, match="no MSH"):
        lab.parse(lab.BROKEN)


def test_every_valid_message_gets_ack_aa(listener):
    for msg, ctrl in [(lab.ADT, "MSG0001"), (lab.ORM, "MSG0002"), (lab.ORU, "MSG0003")]:
        assert send(listener, msg).startswith(f"MSA|AA|{ctrl}")
    assert len(stored()) == 3


def test_resend_is_acked_but_not_stored_twice(listener):
    send(listener, lab.ORU)
    assert send(listener, lab.ORU).startswith("MSA|AA|MSG0003")   # sender must still get its ACK
    assert [r[0] for r in stored()] == ["MSG0003"]                # idempotent on MSH-10


def test_broken_message_gets_ae_and_listener_survives(listener):
    assert send(listener, lab.BROKEN).startswith("MSA|AE|")
    assert send(listener, lab.ADT).startswith("MSA|AA|MSG0001")   # same connection still works


def test_silent_feed_raises_alert_without_any_error(listener):
    send(listener, lab.ADT)
    quiet, stale = lab.feed_states()["NORTHSIDE"]
    assert not stale
    quiet, stale = lab.feed_states(now=time.time() + lab.STALE_AFTER + 1)["NORTHSIDE"]
    assert stale and quiet > lab.STALE_AFTER
