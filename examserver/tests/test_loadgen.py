import argparse
import asyncio
import json
import os
import random
import shutil
import sqlite3
import tempfile
import unittest

from examserver import protocol as p
from examserver.app import App
from examserver.config import Config
from examserver.server_async import AsyncServer
from loadgen.__main__ import jain, main as loadgen_main, pct, summarise
from loadgen.audit import audit
from loadgen.client import Stats, Student, slow_client


class LoadgenSummaryTests(unittest.TestCase):
    def test_pct_and_jain(self):
        self.assertIsNone(pct([], 95))
        self.assertEqual(pct([10, 20, 30, 40], 50), 20)
        self.assertEqual(pct([10, 20, 30, 40], 99), 40)
        self.assertIsNone(jain([]))
        self.assertAlmostEqual(jain([1.0, 1.0, 1.0, 1.0]), 1.0)
        self.assertLess(jain([0.1, 10.0]), 0.6)

    def test_summarise_calculates_setup_and_latency(self):
        st = Stats()
        st.setup = [0.01, 0.95, 3.1]
        st.lat = [
            ("s1", "LOGIN", 0.05),
            ("s1", "SAVE", 0.02),
            ("s2", "SAVE", 0.04),
            ("s1", "SUBMIT", 0.03),
        ]
        st.inc("connects", 3)
        s = summarise(st)
        self.assertEqual(s["counts"]["connects"], 3)
        self.assertEqual(s["setup"]["over_0.9s"], 2)
        self.assertEqual(s["setup"]["over_2.9s"], 1)
        self.assertAlmostEqual(s["latency"]["SAVE"]["mean"], 0.03)
        self.assertGreater(s["jain_save_latency"], 0.8)

    def test_refuses_public_ip(self):
        with self.assertRaises(SystemExit):
            loadgen_main(["--host", "8.8.8.8"])


class AuditTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.db = os.path.join(self.dir, "exam.db")
        c = sqlite3.connect(self.db)
        c.execute("CREATE TABLE saves(student_id TEXT, seq INTEGER, qid INTEGER, answer TEXT)")
        c.execute("CREATE TABLE submits(student_id TEXT, seq INTEGER)")
        c.execute("INSERT INTO saves VALUES ('S1', 1, 2, 'B')")
        c.execute("INSERT INTO saves VALUES ('S1', 2, 3, 'C')")
        c.execute("INSERT INTO submits VALUES ('S1', 3)")
        c.commit()
        c.close()

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def _write_ledger(self, name, data):
        path = os.path.join(self.dir, name)
        with open(path, "w") as f:
            json.dump(data, f)
        return path

    def test_audit_passes_when_all_acked_rows_exist(self):
        lp = self._write_ledger("ok.json", {"S1": {"saves": {"1": [2, "B"], "2": [3, "C"]}, "submit": 3}})
        res = audit(self.db, [lp])
        self.assertEqual(res, {"acked_saves": 2, "lost_saves": 0, "acked_submits": 1, "lost_submits": 0, "duplicates": 0})

    def test_audit_detects_lost_and_duplicate_rows(self):
        c = sqlite3.connect(self.db)
        c.execute("INSERT INTO saves VALUES ('S1', 1, 2, 'B')")
        c.commit()
        c.close()
        lp = self._write_ledger(
            "bad.json",
            {
                "S1": {"saves": {"1": [2, "B"], "9": [0, "A"]}, "submit": 3},
                "S2": {"saves": {}, "submit": 1},
            },
        )
        res = audit(self.db, [lp])
        self.assertEqual(res["lost_saves"], 1)
        self.assertEqual(res["lost_submits"], 1)
        self.assertEqual(res["duplicates"], 1)


class LoadgenIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.db = os.path.join(self.dir, "exam.db")
        cfg = Config(port=0, host="127.0.0.1", db_path=self.db, exam_duration=5.0,
                     frame_timeout=0.3, unauth_timeout=0.4, flush="group")
        self.app = App(cfg)
        self.srv = AsyncServer(cfg, self.app)
        self.srv.start()

    def tearDown(self):
        self.srv.stop()
        self.app.close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_student_run_and_audit_end_to_end(self):
        out = os.path.join(self.dir, "run")
        loadgen_main([
            "--host", "127.0.0.1", "--port", str(self.srv.port),
            "--clients", "5", "--arrival", "0.3", "--save-interval", "0.5",
            "--hb-interval", "0.5", "--spike", "0.5", "--flaky", "0.4",
            "--offline-max", "0.2", "--out", out,
        ])
        res = audit(self.db, [out + ".ledger.json"])
        self.assertEqual(res["lost_saves"], 0)
        self.assertEqual(res["lost_submits"], 0)
        self.assertEqual(res["duplicates"], 0)
        self.assertGreater(res["acked_submits"], 0)
        with open(out + ".summary.json") as f:
            summary = json.load(f)
        self.assertEqual(summary["counts"].get("timer_inconsistent", 0), 0)

    def test_slow_client_is_closed_by_server_frame_timeout(self):
        async def run():
            st = Stats()
            stop = asyncio.Event()
            a = argparse.Namespace(
                host="127.0.0.1", port=self.srv.port,
                slow_ip="", slow_byte_interval=0.15,
            )
            task = asyncio.create_task(slow_client(a, st, stop))
            await asyncio.sleep(0.8)
            stop.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            return st

        st = asyncio.run(run())
        self.assertGreaterEqual(st.count.get("slow_closed_by_server", 0), 1)

    def test_timer_inconsistency_counter_increments_on_backward_jump(self):
        st = Stats()
        a = argparse.Namespace(
            host="127.0.0.1", port=self.srv.port, connect_timeout=2.0,
            timeout=2.0, max_tries=2, nagle=False, per_request=False,
            closer="server", no_backoff=True, n_questions=10, offline_max=0.1,
        )
        stu = Student("T1", a, st, None, random.Random(1))
        stu.remaining = 10.0

        async def check():
            await stu._open()
            r = await stu._exchange({"type": "LOGIN", "student_id": "T1"})
            w = stu.w
            stu.close()
            if w is not None:
                await w.wait_closed()
            return r

        # exam_duration is ~5s, jumping from 10.0 -> ~5s is decreasing, so set remaining=1.0 first
        stu.remaining = 1.0
        asyncio.run(check())
        self.assertGreaterEqual(st.count.get("timer_inconsistent", 0), 1)


if __name__ == "__main__":
    unittest.main()
