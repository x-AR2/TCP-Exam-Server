import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from examserver.limits import Gate, IPLimiter, TokenBucket  # noqa: E402


class TokenBucketTests(unittest.TestCase):
    def test_burst_then_refill(self):
        b = TokenBucket(rate=10, burst=5)
        t = 100.0
        b.last = t
        self.assertTrue(all(b.allow(now=t) for _ in range(5)))
        self.assertFalse(b.allow(now=t))
        self.assertTrue(b.allow(now=t + 0.11))       # 0.11 s * 10/s = 1.1 tokens
        self.assertFalse(b.allow(now=t + 0.11))

    def test_never_exceeds_burst(self):
        b = TokenBucket(rate=100, burst=3)
        b.last = 0.0
        b.allow(now=1000.0)
        self.assertLessEqual(b.tokens, 3)

    def test_retry_after(self):
        b = TokenBucket(rate=4, burst=1)
        b.tokens = 0.0
        self.assertAlmostEqual(b.retry_after(), 0.25)


class IPLimiterTests(unittest.TestCase):
    def test_concurrent_cap_per_ip(self):
        lim = IPLimiter(max_conns=3, rate=1000, burst=1000)
        self.assertTrue(all(lim.admit("1.1.1.1")[0] for _ in range(3)))
        self.assertEqual(lim.admit("1.1.1.1"), (False, "ip_conns"))
        self.assertTrue(lim.admit("2.2.2.2")[0])      # another IP is unaffected
        lim.release("1.1.1.1")
        self.assertTrue(lim.admit("1.1.1.1")[0])

    def test_rate_limit_per_ip(self):
        lim = IPLimiter(max_conns=1000, rate=0.001, burst=2)
        self.assertTrue(lim.admit("a")[0])
        self.assertTrue(lim.admit("a")[0])
        self.assertEqual(lim.admit("a"), (False, "ip_rate"))

    def test_nat_lab_of_200_fits_default_style_limits(self):
        lim = IPLimiter(max_conns=500, rate=100, burst=300)
        self.assertTrue(all(lim.admit("lab")[0] for _ in range(200)))

    def test_strict_limit_locks_out_nat_lab(self):
        lim = IPLimiter(max_conns=20, rate=100, burst=300)
        ok = sum(lim.admit("lab")[0] for _ in range(200))
        self.assertEqual(ok, 20)                       # the other 180 students are rejected

    def test_memory_is_released(self):
        lim = IPLimiter(max_conns=10, rate=1000, burst=1000)
        lim.admit("x")
        lim.release("x")
        # bucket is below burst for a moment; after refill it can be forgotten
        import time
        time.sleep(0.01)
        lim.admit("x")
        lim.release("x")
        self.assertLessEqual(lim.tracked_ips(), 1)


class GateTests(unittest.TestCase):
    def test_connection_cap(self):
        g = Gate(max_conns=2, max_inflight=10, max_paper=1)
        self.assertTrue(g.conn_enter() and g.conn_enter())
        self.assertFalse(g.conn_enter())
        g.conn_leave()
        self.assertTrue(g.conn_enter())

    def test_paper_class_is_separate(self):
        g = Gate(max_conns=10, max_inflight=3, max_paper=1)
        self.assertTrue(g.enter("paper"))
        self.assertFalse(g.enter("paper"))
        self.assertTrue(g.enter("req"))               # normal requests still pass
        g.leave("paper")
        self.assertTrue(g.enter("paper"))


if __name__ == "__main__":
    unittest.main()
