"""End-to-end tests run against BOTH server models with real TCP sockets on localhost."""

import os
import shutil
import socket
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from examserver import protocol as p  # noqa: E402
from examserver.app import App  # noqa: E402
from examserver.config import Config  # noqa: E402
from examserver.server_async import AsyncServer  # noqa: E402
from examserver.server_threaded import ThreadedServer  # noqa: E402


class Client:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=5)

    def rt(self, msg, timeout=5):
        p.send_frame(self.s, msg)
        return p.recv_frame(self.s, timeout, timeout)

    def send_only(self, msg):
        p.send_frame(self.s, msg)

    def closed_by_server(self, wait=2.0):
        self.s.settimeout(wait)
        try:
            return self.s.recv(1) == b""
        except (ConnectionResetError, OSError):
            return True
        except socket.timeout:
            return False

    def close(self):
        try:
            self.s.close()
        except OSError:
            pass


class Base:
    SERVER = None

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.db = os.path.join(self.dir, "t.db")
        self.servers = []

    def tearDown(self):
        for srv, app in self.servers:
            srv.stop()
            app.close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def start(self, **kw):
        base = dict(port=0, host="127.0.0.1", db_path=self.db, exam_duration=120.0)
        base.update(kw)
        cfg = Config(**base)
        app = App(cfg)
        srv = self.SERVER(cfg, app)
        srv.start()
        self.servers.append((srv, app))
        return srv, app

    def stop_last(self):
        srv, app = self.servers.pop()
        srv.stop()
        app.close()

    # ------------------------------------------------------------------ tests
    def test_login_save_duplicate_submit(self):
        srv, _ = self.start()
        c = Client(srv.port)
        r = c.rt({"type": "LOGIN", "student_id": "S1"})
        self.assertTrue(r["ok"])
        self.assertEqual(len(r["token"]), 32)
        self.assertGreater(r["remaining"], 100)
        r1 = c.rt({"type": "SAVE", "seq": 1, "qid": 3, "answer": "B"})
        r2 = c.rt({"type": "SAVE", "seq": 1, "qid": 3, "answer": "B"})
        self.assertEqual((r1["ok"], r1["dup"], r1["seq"]), (True, False, 1))
        self.assertEqual((r2["ok"], r2["dup"]), (True, True))
        self.assertTrue(c.rt({"type": "HEARTBEAT"})["ok"])
        paper = c.rt({"type": "GET_PAPER"})
        self.assertEqual(len(paper["paper"]["questions"]), 50)
        s1 = c.rt({"type": "SUBMIT", "seq": 2})
        self.assertTrue(s1["ok"] and not s1["dup"])
        self.assertTrue(c.closed_by_server())           # server closes first after SUBMIT
        c.close()
        c = Client(srv.port)
        r = c.rt({"type": "LOGIN", "student_id": "S1"})
        self.assertTrue(r["submitted"])
        self.assertEqual(r["saved_seqs"], [1])
        self.assertTrue(c.rt({"type": "SUBMIT", "seq": 2})["dup"])   # idempotent; server closes again
        c.close()
        c = Client(srv.port)
        c.rt({"type": "LOGIN", "student_id": "S1"})
        late = c.rt({"type": "SAVE", "seq": 9, "qid": 0, "answer": "A"})
        self.assertEqual(late["code"], "ALREADY_SUBMITTED")
        c.close()

    def test_requests_before_login_are_refused(self):
        srv, _ = self.start()
        c = Client(srv.port)
        self.assertEqual(c.rt({"type": "SAVE", "seq": 1, "qid": 0, "answer": "A"})["code"], "NOT_LOGGED_IN")
        self.assertEqual(c.rt({"type": "RESUME", "token": "nope"})["code"], "BAD_TOKEN")
        self.assertEqual(c.rt({"type": "NOPE"})["code"], "BAD_TYPE")
        self.assertEqual(c.rt({"type": "LOGIN", "student_id": "bad id!"})["code"], "BAD_REQUEST")
        c.close()

    def test_lost_ack_then_resume_reports_the_save(self):
        srv, _ = self.start()
        c = Client(srv.port)
        tok = c.rt({"type": "LOGIN", "student_id": "S2"})["token"]
        c.send_only({"type": "SAVE", "seq": 1, "qid": 1, "answer": "C"})   # ACK never read
        time.sleep(0.2)
        c.close()
        c2 = Client(srv.port)
        r = c2.rt({"type": "RESUME", "token": tok})
        self.assertEqual(r["saved_seqs"], [1])
        self.assertTrue(c2.rt({"type": "SAVE", "seq": 1, "qid": 1, "answer": "C"})["dup"])
        c2.close()

    def test_new_connection_replaces_old_one(self):
        srv, app = self.start()
        c1 = Client(srv.port)
        tok = c1.rt({"type": "LOGIN", "student_id": "S3"})["token"]
        c2 = Client(srv.port)
        self.assertTrue(c2.rt({"type": "RESUME", "token": tok})["ok"])
        self.assertTrue(c1.closed_by_server())
        self.assertEqual(app.metrics.snapshot()["counters"].get("session_takeover"), 1)
        self.assertTrue(c2.rt({"type": "HEARTBEAT"})["ok"])
        c1.close()
        c2.close()

    def test_unauthenticated_connection_times_out(self):
        srv, app = self.start(unauth_timeout=0.3)
        c = Client(srv.port)
        self.assertTrue(c.closed_by_server(2.0))
        time.sleep(0.1)
        self.assertEqual(app.metrics.snapshot()["counters"].get("timeout_unauth"), 1)
        c.close()

    def test_idle_logged_in_connection_times_out(self):
        srv, _ = self.start(idle_timeout=0.4)
        c = Client(srv.port)
        c.rt({"type": "LOGIN", "student_id": "S4"})
        self.assertTrue(c.closed_by_server(2.0))
        c.close()

    def test_slow_sender_stalling_a_frame_is_dropped(self):
        srv, app = self.start(frame_timeout=0.3)
        c = Client(srv.port)
        c.s.sendall(p.HEADER.pack(40) + b"{")      # promise 40 bytes, send 1
        self.assertTrue(c.closed_by_server(2.0))
        time.sleep(0.1)
        self.assertEqual(app.metrics.snapshot()["counters"].get("timeout_frame"), 1)
        c.close()

    def test_request_split_into_tiny_pieces_works(self):
        srv, _ = self.start()
        c = Client(srv.port)
        data = p.encode({"type": "LOGIN", "student_id": "S5"})
        for i in range(0, len(data), 3):
            c.s.sendall(data[i:i + 3])
            time.sleep(0.002)
        self.assertTrue(p.recv_frame(c.s, 5, 5)["ok"])
        c.close()

    def test_oversized_frame_closes_connection(self):
        srv, app = self.start()
        c = Client(srv.port)
        c.s.sendall(p.HEADER.pack(10 * 1024 * 1024))
        self.assertTrue(c.closed_by_server(2.0))
        time.sleep(0.1)
        self.assertEqual(app.metrics.snapshot()["counters"].get("protocol_errors"), 1)
        c.close()

    def test_restart_keeps_acknowledged_answers_and_deadline(self):
        srv, app = self.start()
        end1 = app.svc.exam_end
        c = Client(srv.port)
        tok = c.rt({"type": "LOGIN", "student_id": "S6"})["token"]
        for i in range(1, 6):
            self.assertTrue(c.rt({"type": "SAVE", "seq": i, "qid": i, "answer": "D"})["ok"])
        c.close()
        self.stop_last()                                  # server goes away
        srv2, app2 = self.start()                         # restarted on the same database
        self.assertEqual(app2.svc.exam_end, end1)         # same authoritative deadline
        self.assertEqual(app2.restored_sessions, 1)
        c = Client(srv2.port)
        r = c.rt({"type": "RESUME", "token": tok})
        self.assertEqual(r["saved_seqs"], [1, 2, 3, 4, 5])
        c.close()

    def test_connection_cap_gives_graceful_busy(self):
        srv, _ = self.start(max_conns=1)
        c1 = Client(srv.port)
        c1.rt({"type": "LOGIN", "student_id": "S7"})
        c2 = Client(srv.port)
        r = p.recv_frame(c2.s, 3, 3)
        self.assertEqual(r["type"], "BUSY")
        self.assertEqual(r["reason"], "server_full")
        self.assertGreater(r["retry_after_ms"], 0)
        c1.close()
        c2.close()

    def test_per_ip_cap_applies_before_login(self):
        srv, _ = self.start(ip_max_conns=2)
        a, b, c = Client(srv.port), Client(srv.port), Client(srv.port)
        r = p.recv_frame(c.s, 3, 3)
        self.assertEqual((r["type"], r["reason"]), ("BUSY", "ip_conns"))
        for x in (a, b, c):
            x.close()

    def test_many_students_behind_one_ip_each_get_service(self):
        """NAT lab: 60 students from the same IP are fine with the default loose per-IP limit."""
        srv, _ = self.start()
        clients = [Client(srv.port) for _ in range(60)]
        for i, c in enumerate(clients):
            self.assertTrue(c.rt({"type": "LOGIN", "student_id": "N%d" % i})["ok"])
        for c in clients:
            c.close()

    def test_per_session_rate_limit(self):
        srv, _ = self.start(sess_rate=1.0, sess_burst=3.0)
        c = Client(srv.port)
        c.rt({"type": "LOGIN", "student_id": "S8"})
        codes = [c.rt({"type": "HEARTBEAT"}).get("code", "ok") for _ in range(6)]
        self.assertIn("RATE_LIMITED", codes)
        self.assertEqual(codes[0], "ok")
        c.close()

    def test_bye_makes_server_close_first(self):
        srv, _ = self.start()
        c = Client(srv.port)
        c.rt({"type": "LOGIN", "student_id": "S9"})
        self.assertTrue(c.rt({"type": "HEARTBEAT", "bye": True})["ok"])
        self.assertTrue(c.closed_by_server())
        c.close()

    def test_exam_closed_after_deadline_plus_grace(self):
        srv, _ = self.start(exam_duration=0.3, grace=0.0)
        c = Client(srv.port)
        c.rt({"type": "LOGIN", "student_id": "S10"})
        time.sleep(0.5)
        self.assertEqual(c.rt({"type": "SAVE", "seq": 1, "qid": 0, "answer": "A"})["code"], "EXAM_CLOSED")
        self.assertEqual(c.rt({"type": "HEARTBEAT"})["remaining"], 0.0)
        c.close()

    def test_flush_policies_both_acknowledge_only_after_commit(self):
        for flush in ("per_save", "group"):
            self.db = os.path.join(self.dir, flush + ".db")
            srv, _ = self.start(flush=flush)
            c = Client(srv.port)
            c.rt({"type": "LOGIN", "student_id": "S11"})
            for i in range(1, 11):
                self.assertTrue(c.rt({"type": "SAVE", "seq": i, "qid": 0, "answer": "A"})["ok"])
            # a separate DB connection must already see all 10 acknowledged rows
            import sqlite3
            db = sqlite3.connect(self.db)
            try:
                n = db.execute("SELECT COUNT(*) FROM saves").fetchone()[0]
            finally:
                db.close()
            self.assertEqual(n, 10)
            c.close()
            self.stop_last()

    def test_grace_window_accepts_saves_before_closing(self):
        srv, _ = self.start(exam_duration=0.25, grace=0.5)
        c = Client(srv.port)
        c.rt({"type": "LOGIN", "student_id": "S12"})
        time.sleep(0.35)  # past exam_duration, still inside grace window
        r = c.rt({"type": "SAVE", "seq": 1, "qid": 0, "answer": "A"})
        self.assertTrue(r["ok"])
        self.assertEqual(r["remaining"], 0.0)
        time.sleep(0.55)  # now past exam_duration + grace
        self.assertEqual(c.rt({"type": "SAVE", "seq": 2, "qid": 0, "answer": "B"})["code"], "EXAM_CLOSED")
        c.close()

    def test_resume_after_submit_and_restart_preserves_submitted(self):
        srv, _ = self.start()
        c = Client(srv.port)
        tok = c.rt({"type": "LOGIN", "student_id": "S13"})["token"]
        self.assertTrue(c.rt({"type": "SAVE", "seq": 1, "qid": 0, "answer": "A"})["ok"])
        self.assertTrue(c.rt({"type": "SUBMIT", "seq": 2})["ok"])
        c.close()
        self.stop_last()
        srv2, _ = self.start()
        c2 = Client(srv2.port)
        r = c2.rt({"type": "RESUME", "token": tok})
        self.assertTrue(r["ok"])
        self.assertTrue(r["submitted"])
        self.assertEqual(r["saved_seqs"], [1])
        self.assertTrue(c2.rt({"type": "SUBMIT", "seq": 2})["dup"])
        c2.close()

    def test_out_of_order_save_seqs_survive_restart(self):
        srv, _ = self.start()
        c = Client(srv.port)
        tok = c.rt({"type": "LOGIN", "student_id": "S14"})["token"]
        self.assertTrue(c.rt({"type": "SAVE", "seq": 5, "qid": 1, "answer": "D"})["ok"])
        self.assertTrue(c.rt({"type": "SAVE", "seq": 2, "qid": 1, "answer": "B"})["ok"])
        c.close()
        self.stop_last()
        srv2, _ = self.start()
        c2 = Client(srv2.port)
        r = c2.rt({"type": "RESUME", "token": tok})
        self.assertEqual(r["saved_seqs"], [2, 5])
        self.assertEqual(r["last_seq"], 5)
        c2.close()

    def test_max_inflight_sheds_with_busy(self):
        srv, app = self.start(max_inflight=1, max_paper_inflight=1)
        self.assertTrue(app.gate.enter("req"))
        try:
            c = Client(srv.port)
            r = c.rt({"type": "LOGIN", "student_id": "S15"})
            self.assertEqual(r["type"], "BUSY")
            self.assertEqual(r["reason"], "overloaded_req")
            c.close()
        finally:
            app.gate.leave("req")

    def test_max_paper_inflight_sheds_paper_only(self):
        srv, app = self.start(max_inflight=10, max_paper_inflight=1)
        c = Client(srv.port)
        self.assertTrue(c.rt({"type": "LOGIN", "student_id": "S16"})["ok"])
        self.assertTrue(app.gate.enter("paper"))
        try:
            r_paper = c.rt({"type": "GET_PAPER"})
            self.assertEqual(r_paper["type"], "BUSY")
            self.assertEqual(r_paper["reason"], "overloaded_paper")
            self.assertTrue(c.rt({"type": "HEARTBEAT"})["ok"])
        finally:
            app.gate.leave("paper")
        c.close()

    def test_write_timeout_closes_stalled_reader(self):
        srv, app = self.start(write_timeout=0.25, paper_kb=512, sndbuf=4096)
        c = Client(srv.port)
        c.s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        try:
            self.assertTrue(c.rt({"type": "LOGIN", "student_id": "S17"})["ok"])
            # Send pipelined GET_PAPER requests and stop reading so kernel send buffer fills
            for _ in range(32):
                c.send_only({"type": "GET_PAPER"})
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                cnt = app.metrics.snapshot()["counters"]
                if cnt.get("timeout_write", 0) + cnt.get("conn_errors", 0) >= 1:
                    break
                time.sleep(0.05)
            cnt = app.metrics.snapshot()["counters"]
            self.assertGreaterEqual(cnt.get("timeout_write", 0) + cnt.get("conn_errors", 0), 1)
            self.assertGreaterEqual(cnt.get("closed", 0), 1)
        finally:
            c.close()


class ThreadedTests(Base, unittest.TestCase):
    SERVER = ThreadedServer


class AsyncTests(Base, unittest.TestCase):
    SERVER = AsyncServer


if __name__ == "__main__":
    unittest.main()
