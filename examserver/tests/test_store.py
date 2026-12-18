import os
import sqlite3
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from examserver.store import Store  # noqa: E402


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.path = os.path.join(self.dir, "t.db")

    def rows(self, sql, *a):
        c = sqlite3.connect(self.path)
        try:
            return c.execute(sql, a).fetchall()
        finally:
            c.close()

    def test_save_is_idempotent(self):
        for flush in ("per_save", "group"):
            path = os.path.join(self.dir, flush + ".db")
            s = Store(path, flush=flush)
            r1 = s.put_save("S1", 1, 0, "A").result(5)
            r2 = s.put_save("S1", 1, 0, "A").result(5)
            self.assertEqual((r1["dup"], r2["dup"]), (False, True))
            s.close()
            c = sqlite3.connect(path)
            self.assertEqual(c.execute("SELECT COUNT(*) FROM saves").fetchone()[0], 1)
            c.close()

    def test_data_survives_reopen(self):
        s = Store(self.path)
        s.put_session("S1", "tok", 1.0).result(5)
        s.put_save("S1", 1, 2, "B").result(5)
        s.put_submit("S1", 2).result(5)
        s.close()
        s2 = Store(self.path)
        sessions, saves, submits = s2.load_all()
        s2.close()
        self.assertEqual(sessions, [("S1", "tok", 1.0)])
        self.assertEqual(saves, [("S1", 1, 2)])
        self.assertEqual(submits, [("S1", 2)])

    def test_submit_freezes_saves_and_is_idempotent(self):
        s = Store(self.path)
        s.put_save("S1", 1, 0, "A").result(5)
        self.assertFalse(s.put_submit("S1", 2).result(5)["dup"])
        self.assertTrue(s.put_submit("S1", 2).result(5)["dup"])
        self.assertEqual(s.put_save("S1", 3, 0, "C").result(5), {"rejected": "submitted"})
        self.assertTrue(s.put_save("S1", 1, 0, "A").result(5)["dup"])   # old retry still acked
        s.close()
        self.assertEqual(self.rows("SELECT COUNT(*) FROM saves")[0][0], 1)

    def test_group_commit_batches_many_ops_into_few_commits(self):
        s = Store(self.path, flush="group", group_window_ms=20)
        futs = [s.put_save("S%d" % i, 1, 0, "A") for i in range(200)]
        for f in futs:
            f.result(10)
        s.close()
        self.assertEqual(s.ops, 200)
        self.assertLess(s.commits, 50)
        self.assertGreater(s.max_batch, 1)

    def test_per_save_commits_each_op(self):
        s = Store(self.path, flush="per_save")
        for i in range(20):
            s.put_save("S1", i + 1, 0, "A").result(5)
        s.close()
        self.assertEqual(s.commits, 20)
        self.assertEqual(s.max_batch, 1)

    def test_concurrent_writers(self):
        s = Store(self.path)
        errors = []

        def work(k):
            try:
                for i in range(50):
                    s.put_save("S%d" % k, i + 1, 0, "A").result(10)
            except Exception as exc:       # pragma: no cover
                errors.append(exc)

        ts = [threading.Thread(target=work, args=(k,)) for k in range(8)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        s.close()
        self.assertEqual(errors, [])
        self.assertEqual(self.rows("SELECT COUNT(*) FROM saves")[0][0], 400)

    def test_meta_keeps_first_value(self):
        s = Store(self.path)
        self.assertEqual(s.set_meta_if_absent("exam_end", "100"), "100")
        self.assertEqual(s.set_meta_if_absent("exam_end", "999"), "100")
        s.close()

    def test_commit_happens_before_result(self):
        """When a future completes, a separate connection must already see the row."""
        s = Store(self.path)
        s.put_save("S1", 1, 0, "A").result(5)
        self.assertEqual(self.rows("SELECT COUNT(*) FROM saves")[0][0], 1)
        s.close()


if __name__ == "__main__":
    unittest.main()
