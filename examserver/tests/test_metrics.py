import json
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from examserver.metrics import Histogram, Metrics, proc_stats  # noqa: E402


class HistogramTests(unittest.TestCase):
    def test_empty_summary(self):
        h = Histogram()
        s = h.summary()
        self.assertEqual(s["count"], 0)
        self.assertEqual(s["mean"], 0.0)
        self.assertEqual(s["p50"], 0.0)
        self.assertEqual(s["p99"], 0.0)
        self.assertEqual(s["max"], 0.0)

    def test_observations_and_percentiles(self):
        h = Histogram()
        for i in range(1, 101):
            h.observe(i * 0.001)  # 1 ms .. 100 ms
        s = h.summary()
        self.assertEqual(s["count"], 100)
        self.assertAlmostEqual(s["mean"], 0.0505, places=4)
        self.assertAlmostEqual(s["max"], 0.100, places=4)
        self.assertGreaterEqual(s["p50"], 0.048)
        self.assertLessEqual(s["p50"], 0.055)
        self.assertGreaterEqual(s["p95"], 0.092)
        self.assertLessEqual(s["p95"], 0.100)
        self.assertGreaterEqual(s["p99"], 0.097)
        self.assertLessEqual(s["p99"], 0.100)

    def test_very_small_and_large_values_are_clamped(self):
        h = Histogram()
        h.observe(1e-9)
        h.observe(1000.0)
        s = h.summary()
        self.assertEqual(s["count"], 2)
        self.assertEqual(h.percentile(50), Histogram.BASE)
        self.assertEqual(s["max"], 1000.0)


class MetricsTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_counters_gauges_and_histograms(self):
        m = Metrics()
        val = [3]
        m.gauge("queue", lambda: val[0])
        m.gauge("broken", lambda: 1 / 0)
        m.inc("accepts", 4)
        m.observe("lat_SAVE", 0.012)
        snap = m.snapshot()
        self.assertEqual(snap["counters"]["accepts"], 4)
        self.assertEqual(snap["gauges"]["queue"], 3)
        self.assertIsNone(snap["gauges"]["broken"])
        self.assertEqual(snap["hist"]["lat_SAVE"]["count"], 1)
        self.assertIn("cpu_seconds", snap["proc"])

    def test_concurrent_updates(self):
        m = Metrics()

        def worker():
            for _ in range(200):
                m.inc("hits")
                m.observe("lat", 0.002)

        ts = [threading.Thread(target=worker) for _ in range(6)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        snap = m.snapshot()
        self.assertEqual(snap["counters"]["hits"], 1200)
        self.assertEqual(snap["hist"]["lat"]["count"], 1200)

    def test_jsonl_logger_writes_snapshots_and_final_line(self):
        path = os.path.join(self.dir, "sub", "metrics.jsonl")
        m = Metrics()
        m.inc("req_SAVE", 2)
        m.start_logger(path, interval=0.05)
        time.sleep(0.16)
        m.inc("req_SUBMIT", 1)
        m.stop()
        with open(path) as f:
            lines = [json.loads(line) for line in f if line.strip()]
        self.assertGreaterEqual(len(lines), 2)
        self.assertEqual(lines[-1]["counters"]["req_SAVE"], 2)
        self.assertEqual(lines[-1]["counters"]["req_SUBMIT"], 1)
        self.assertIsInstance(proc_stats()["cpu_seconds"], float)


if __name__ == "__main__":
    unittest.main()
